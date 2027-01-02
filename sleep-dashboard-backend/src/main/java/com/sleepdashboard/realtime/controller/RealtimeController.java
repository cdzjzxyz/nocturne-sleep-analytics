package com.sleepdashboard.realtime.controller;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sleepdashboard.common.Result;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 实时数仓（Kafka + Flink + ClickHouse）参考流算子监控概览接口。
 * <p>
 * 读取 {@code realtime/benchmark_report.json} 快照并执行 200ms ClickHouse 存活探测，
 * 显式标注 {@code engine: python_reference_pipeline}，避免混淆单机参考算子压测与分布式集群吞吐。
 */
@Tag(name = "实时数仓监控概览")
@RestController
@RequestMapping("/api/realtime")
public class RealtimeController {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int PROBE_TIMEOUT_MS = 200;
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

        // 确保引擎来源字段始终诚实明确
        payload.putIfAbsent("engine", "python_reference_pipeline");

        boolean chAlive = probeClickHouse(clickHousePingUrl);
        payload.put("report_loaded", reportLoaded);
        payload.put("clickhouse_connected", chAlive);
        payload.put("clickhouse_probe_target", sanitizeProbeTarget(clickHousePingUrl));
        payload.put("data_source_mode", chAlive ? "clickhouse_reachable_with_snapshot" : "reference_snapshot");
        return payload;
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
