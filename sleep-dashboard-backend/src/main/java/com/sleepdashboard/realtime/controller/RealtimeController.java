package com.sleepdashboard.realtime.controller;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sleepdashboard.common.Result;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 实时数仓（Kafka + Flink + ClickHouse）监控概览接口。
 * <p>
 * 优先探测并直查 ClickHouse {@code sleep_rt} 实时表（200ms 探活 / 500ms 查询超时，熔断保护）；
 * 当 ClickHouse 离线或尚无实时写入数据时，自动回退 {@code realtime/benchmark_report.json} 快照，
 * 并显式返回 {@code data_source_mode} 与 {@code engine}，严格区分单机参考压测与实时集群数据。
 */
@Tag(name = "实时数仓监控概览")
@RestController
@RequestMapping("/api/realtime")
public class RealtimeController {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int PROBE_TIMEOUT_MS = 200;
    private static final int QUERY_TIMEOUT_MS = 500;
    private static final String DEFAULT_CH_PING = "http://localhost:8123/ping";

    @Operation(summary = "获取实时数仓 KPI、CEP 收敛、DLQ 分布、Lookup 命中率与 DWS 窗口样本")
    @GetMapping("/overview")
    public Result<Map<String, Object>> overview() {
        String customReport = System.getenv("REALTIME_BENCHMARK_PATH");
        String chPing = System.getenv("CLICKHOUSE_PING_URL");
        if (chPing == null || chPing.trim().isEmpty()) {
            chPing = DEFAULT_CH_PING;
        }
        Path reportPath = resolveReportPath(customReport);
        return Result.success(loadOverview(reportPath, chPing));
    }

    public static Path resolveReportPath(String customPath) {
        if (customPath != null && !customPath.trim().isEmpty()) {
            Path p = Paths.get(customPath.trim());
            if (Files.isRegularFile(p)) {
                return p;
            }
        }
        List<Path> candidates = Arrays.asList(
                Paths.get("../realtime/benchmark_report.json"),
                Paths.get("realtime/benchmark_report.json")
        );
        for (Path candidate : candidates) {
            if (Files.isRegularFile(candidate)) {
                return candidate.normalize();
            }
        }
        return Paths.get("../realtime/benchmark_report.json");
    }

    public static Map<String, Object> loadOverview(Path reportPath, String clickHousePingUrl) {
        Map<String, Object> payload = new LinkedHashMap<>();
        boolean reportLoaded = false;

        if (reportPath != null && Files.isRegularFile(reportPath)) {
            try {
                byte[] bytes = Files.readAllBytes(reportPath);
                Map<String, Object> parsed = OBJECT_MAPPER.readValue(
                        bytes, new TypeReference<Map<String, Object>>() {});
                payload.putAll(parsed);
                reportLoaded = true;
            } catch (IOException ex) {
                payload.put("report_error", ex.getMessage());
            }
        }

        if (!reportLoaded) {
            payload.put("engine", "python_reference_pipeline");
            payload.put("engine_note", "未找到 realtime/benchmark_report.json，请先运行 python realtime/benchmark_rt_dw.py --scale 5 --save-report");
            payload.put("total_events_in", 0);
            payload.put("dwd_valid_events", 0);
            payload.put("duplicate_events_dropped", 0);
            payload.put("dlq_dirty_intercepted", 0);
            payload.put("dlq_late_intercepted", 0);
            payload.put("dlq_reason_counts", Collections.emptyMap());
            payload.put("dws_5min_windows_emitted", 0);
            payload.put("raw_alert_candidates", 0);
            payload.put("cep_critical_alerts", 0);
            payload.put("alerts_suppressed", 0);
            payload.put("ads_high_risk_alerts", 0);
            payload.put("lookup_cache_hits", 0);
            payload.put("lookup_cache_misses", 0);
            payload.put("lookup_cache_hit_rate_pct", 0.0);
            payload.put("dws_sample_windows", Collections.emptyList());
        }

        payload.putIfAbsent("engine", "python_reference_pipeline");

        boolean chAlive = probeClickHouse(clickHousePingUrl);
        String sourceMode = "reference_snapshot";

        if (chAlive) {
            String baseUrl = deriveClickHouseBaseUrl(clickHousePingUrl);
            boolean overlaid = tryOverlayLiveClickHouse(payload, baseUrl);
            sourceMode = overlaid ? "clickhouse_live" : "clickhouse_reachable_with_snapshot";
        }

        payload.put("report_loaded", reportLoaded);
        payload.put("clickhouse_connected", chAlive);
        payload.put("clickhouse_probe_target", sanitizeProbeTarget(clickHousePingUrl));
        payload.put("data_source_mode", sourceMode);
        return payload;
    }

    static boolean tryOverlayLiveClickHouse(Map<String, Object> payload, String baseUrl) {
        if (baseUrl == null || baseUrl.isEmpty()) {
            return false;
        }
        try {
            List<Map<String, Object>> windows = queryClickHouseJsonRows(
                    baseUrl,
                    "SELECT toString(window_start) AS window_start, toString(window_end) AS window_end, "
                            + "region, device_model, event_count, unique_users, avg_sleep_score, "
                            + "avg_spo2_min, avg_stress_score, high_risk_count, high_risk_rate_pct "
                            + "FROM sleep_rt.rt_dws_sleep_region_5m "
                            + "ORDER BY window_start DESC LIMIT 30 FORMAT JSON"
            );
            if (windows.isEmpty()) {
                return false;
            }
            payload.put("dws_sample_windows", windows);
            payload.put("dws_5min_windows_emitted", windows.size());
            payload.put("engine", "clickhouse_live_stream");
            payload.put("engine_note", "直连 ClickHouse sleep_rt 实时表（rt_dws_sleep_region_5m / rt_dwd_sleep_cep_alerts / rt_dwd_sleep_dlq）");

            List<Map<String, Object>> cepCntRows = queryClickHouseJsonRows(
                    baseUrl,
                    "SELECT count() AS cnt FROM sleep_rt.rt_dwd_sleep_cep_alerts FORMAT JSON"
            );
            if (!cepCntRows.isEmpty() && cepCntRows.get(0).get("cnt") != null) {
                payload.put("cep_critical_alerts", Long.parseLong(String.valueOf(cepCntRows.get(0).get("cnt"))));
            }

            List<Map<String, Object>> dlqRows = queryClickHouseJsonRows(
                    baseUrl,
                    "SELECT reject_reason, count() AS cnt FROM sleep_rt.rt_dwd_sleep_dlq "
                            + "GROUP BY reject_reason ORDER BY cnt DESC FORMAT JSON"
            );
            if (!dlqRows.isEmpty()) {
                Map<String, Long> dlqMap = new LinkedHashMap<>();
                for (Map<String, Object> row : dlqRows) {
                    String reason = String.valueOf(row.get("reject_reason"));
                    long cnt = Long.parseLong(String.valueOf(row.get("cnt")));
                    dlqMap.put(reason, cnt);
                }
                payload.put("dlq_reason_counts", dlqMap);
            }
            return true;
        } catch (Exception ignored) {
            return false;
        }
    }

    static List<Map<String, Object>> queryClickHouseJsonRows(String baseUrl, String sql) throws IOException {
        String encoded = URLEncoder.encode(sql, StandardCharsets.UTF_8.name());
        URL url = URI.create(baseUrl + "/?query=" + encoded).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        try {
            conn.setRequestMethod("GET");
            conn.setConnectTimeout(QUERY_TIMEOUT_MS);
            conn.setReadTimeout(QUERY_TIMEOUT_MS);
            int code = conn.getResponseCode();
            if (code < 200 || code >= 300) {
                return Collections.emptyList();
            }
            String body = readUtf8(conn.getInputStream());
            Map<String, Object> parsed = OBJECT_MAPPER.readValue(body, new TypeReference<Map<String, Object>>() {});
            Object rows = parsed.get("data");
            if (rows instanceof List) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> typed = (List<Map<String, Object>>) rows;
                return typed;
            }
            return Collections.emptyList();
        } finally {
            conn.disconnect();
        }
    }

    private static String readUtf8(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = in.read(buf)) != -1) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    static String deriveClickHouseBaseUrl(String pingUrl) {
        if (pingUrl == null || pingUrl.trim().isEmpty()) {
            return "";
        }
        String trimmed = pingUrl.trim();
        if (trimmed.endsWith("/ping")) {
            return trimmed.substring(0, trimmed.length() - 5);
        }
        return trimmed.endsWith("/") ? trimmed.substring(0, trimmed.length() - 1) : trimmed;
    }

    public static boolean probeClickHouse(String pingUrl) {
        if (pingUrl == null || pingUrl.trim().isEmpty()) {
            return false;
        }
        HttpURLConnection conn = null;
        try {
            URL url = URI.create(pingUrl.trim()).toURL();
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("GET");
            conn.setConnectTimeout(PROBE_TIMEOUT_MS);
            conn.setReadTimeout(PROBE_TIMEOUT_MS);
            int code = conn.getResponseCode();
            return code >= 200 && code < 300;
        } catch (Exception ignored) {
            return false;
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private static String sanitizeProbeTarget(String pingUrl) {
        try {
            URI uri = URI.create(pingUrl.trim());
            int port = uri.getPort();
            return port > 0 ? uri.getHost() + ":" + port : uri.getHost();
        } catch (Exception ignored) {
            return "localhost:8123";
        }
    }
}
