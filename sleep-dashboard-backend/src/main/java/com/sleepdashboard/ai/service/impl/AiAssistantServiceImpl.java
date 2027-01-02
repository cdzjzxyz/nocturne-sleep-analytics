package com.sleepdashboard.ai.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sleepdashboard.ai.service.AiAssistantService;
import com.sleepdashboard.auth.dto.UserVO;
import com.sleepdashboard.auth.service.SysUserService;
import com.sleepdashboard.auth.util.UserContext;
import com.sleepdashboard.prediction.dto.PredictRequest;
import com.sleepdashboard.prediction.dto.PredictResponse;
import com.sleepdashboard.prediction.service.PredictionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import javax.annotation.PostConstruct;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Nocturne 睡眠健康 AI 智能体服务（支持 Function Calling + 3 轮熔断 + SSE 流式输出 + 管理员群体模式）
 * 注册 3 个真实业务工具：
 * 1. get_cohort_sleep_overview：查 MySQL 全量人群统计、聚类分布与模型真实指标（彻底解决 root 管理员无个人记录问题）
 * 2. get_user_sleep_profile：按 user_id 查询任意指定用户或当前登录用户的真实监测画像
 * 3. predict_sleep_score_pmml：调用已加载的 JPMML RandomForestRegressor 执行实时睡眠得分预测
 */
@Service
public class AiAssistantServiceImpl implements AiAssistantService {

    private static final Logger log = LoggerFactory.getLogger(AiAssistantServiceImpl.class);
    private static final int MAX_HISTORY_MESSAGES = 6;
    private static final int MAX_TOOL_ROUNDS = 3;
    private static final Pattern USER_ID_PATTERN = Pattern.compile("(user_\\d{3,6})", Pattern.CASE_INSENSITIVE);
    private static final Pattern STRESS_PATTERN = Pattern.compile("压力[^0-9]{0,6}(\\d{1,3}(?:\\.\\d+)?)");
    private static final Pattern SCREEN_PATTERN = Pattern.compile("屏幕[^0-9]{0,6}(\\d{1,3}(?:\\.\\d+)?)");
    private static final Pattern CAFFEINE_PATTERN = Pattern.compile("咖啡因[^0-9]{0,6}(\\d{1,3}(?:\\.\\d+)?)");
    private static final Pattern STEPS_PATTERN = Pattern.compile("步数[^0-9]{0,6}(\\d{3,5})");

    private final ExecutorService sseExecutor = Executors.newCachedThreadPool();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private SysUserService sysUserService;

    @Autowired(required = false)
    private PredictionService predictionService;

    @Value("${sleep-dashboard.ai.llm-url:https://api.deepseek.com}")
    private String llmUrl;

    @Value("${sleep-dashboard.ai.llm-key:}")
    private String llmKey;

    @Value("${sleep-dashboard.ai.model-name:deepseek-chat}")
    private String modelName;

    @Value("${sleep-dashboard.ai.max-tokens:2400}")
    private int maxTokens = 2400;

    @Value("${sleep-dashboard.ai.connect-timeout-ms:10000}")
    private int connectTimeoutMs = 10000;

    @Value("${sleep-dashboard.ai.read-timeout-ms:90000}")
    private int readTimeoutMs = 90000;

    private RestTemplate restTemplate;

    public static String normalizeChatCompletionsUrl(String rawUrl) {
        String trimmed = rawUrl == null ? "" : rawUrl.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        if (trimmed.isEmpty()) {
            return "https://api.deepseek.com/chat/completions";
        }
        if (trimmed.endsWith("/chat/completions")) {
            return trimmed;
        }
        return trimmed + "/chat/completions";
    }

    private void loadDotEnvFallback() {
        if (llmKey != null && !llmKey.trim().isEmpty()) {
            return;
        }
        List<Path> candidates = Arrays.asList(Paths.get(".env"), Paths.get("..", ".env"));
        for (Path p : candidates) {
            if (!Files.isRegularFile(p)) {
                continue;
            }
            try {
                Map<String, String> env = new HashMap<>();
                for (String raw : Files.readAllLines(p, StandardCharsets.UTF_8)) {
                    String line = raw.trim();
                    if (line.isEmpty() || line.startsWith("#") || !line.contains("=")) {
                        continue;
                    }
                    int idx = line.indexOf('=');
                    String k = line.substring(0, idx).trim();
                    String v = line.substring(idx + 1).trim();
                    if ((v.startsWith("\"") && v.endsWith("\"")) || (v.startsWith("'") && v.endsWith("'"))) {
                        v = v.substring(1, v.length() - 1);
                    }
                    env.put(k, v);
                }
                String fileKey = env.getOrDefault("LLM_API_KEY", env.getOrDefault("DEEPSEEK_API_KEY", "")).trim();
                if (!fileKey.isEmpty() && !fileKey.startsWith("sk-your")) {
                    this.llmKey = fileKey;
                }
                String fileUrl = env.getOrDefault("LLM_BASE_URL", env.getOrDefault("DEEPSEEK_API_URL", "")).trim();
                if (!fileUrl.isEmpty()) {
                    this.llmUrl = fileUrl;
                }
                String fileModel = env.getOrDefault("LLM_MODEL", env.getOrDefault("DEEPSEEK_MODEL", "")).trim();
                if (!fileModel.isEmpty()) {
                    this.modelName = fileModel;
                }
            } catch (IOException ignored) {
                // ignore unreadable .env
            }
            break;
        }
    }

    @PostConstruct
    public void initRestTemplate() {
        loadDotEnvFallback();
        this.llmUrl = normalizeChatCompletionsUrl(this.llmUrl);
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(connectTimeoutMs);
        factory.setReadTimeout(readTimeoutMs);
        this.restTemplate = new RestTemplate(factory);
    }

    @Override
    public String chat(String message) {
        return chat(message, Collections.emptyList());
    }

    @Override
    public String chat(String message, List<Map<String, String>> history) {
        Map<String, Object> result = chatWithTrace(message, history);
        return String.valueOf(result.getOrDefault("reply", ""));
    }

    @Override
    public Map<String, Object> chatWithTrace(String message, List<Map<String, String>> history) {
        return executeAgent(message, history, UserContext.getUserId());
    }

    @Override
    public void streamChat(String message, List<Map<String, String>> history, Long userId, SseEmitter emitter) {
        sseExecutor.submit(() -> {
            long startNs = System.nanoTime();
            try {
                if (message == null || message.trim().isEmpty()) {
                    sendSseEvent(emitter, "error", Collections.singletonMap("message", "提问内容不能为空"));
                    emitter.complete();
                    return;
                }
                if (userId == null) {
                    sendSseEvent(emitter, "token", Collections.singletonMap("delta", "未登录，请先登录系统。"));
                    Map<String, Object> donePayload = new LinkedHashMap<>();
                    donePayload.put("mode", "unauthenticated");
                    donePayload.put("latencyMs", 0L);
                    sendSseEvent(emitter, "done", donePayload);
                    emitter.complete();
                    return;
                }

                UserVO userVO = sysUserService.getLoginUserInfo(userId);
                String currentUsername = userVO != null ? userVO.getUsername() : "root";
                boolean hasPersonalData = hasUserRecords(currentUsername);
                List<Map<String, Object>> traces = new ArrayList<>();

                String mode = "local_tool_router";
                boolean handledByLlm = false;
                AtomicBoolean streamedAnyToken = new AtomicBoolean(false);

                if (llmKey != null && !llmKey.trim().isEmpty()) {
                    try {
                        handledByLlm = runDeepSeekFunctionCallingStream(
                                message, history, currentUsername, hasPersonalData, traces, emitter, streamedAnyToken);
                        if (handledByLlm) {
                            mode = "deepseek_tool_calling_stream";
                        }
                    } catch (Exception e) {
                        log.warn("[AiAssistant] DeepSeek 流式 Tool Calling 异常 ({}), 已输出 token={}",
                                e.getMessage(), streamedAnyToken.get());
                        if (streamedAnyToken.get()) {
                            handledByLlm = true;
                            mode = "deepseek_tool_calling_stream_partial";
                        }
                    }
                }

                if (!handledByLlm) {
                    traces.clear();
                    String reply = runLocalToolRouter(message, currentUsername, hasPersonalData, traces);
                    for (Map<String, Object> trace : traces) {
                        sendSseEvent(emitter, "trace", trace);
                    }
                    int chunkSize = 18;
                    for (int i = 0; i < reply.length(); i += chunkSize) {
                        String chunk = reply.substring(i, Math.min(reply.length(), i + chunkSize));
                        sendSseEvent(emitter, "token", Collections.singletonMap("delta", chunk));
                        Thread.sleep(12);
                    }
                }

                Map<String, Object> donePayload = new LinkedHashMap<>();
                donePayload.put("mode", mode);
                donePayload.put("latencyMs", (System.nanoTime() - startNs) / 1_000_000L);
                sendSseEvent(emitter, "done", donePayload);
                emitter.complete();
            } catch (Exception e) {
                log.error("[AiAssistant] SSE 流式执行异常", e);
                try {
                    sendSseEvent(emitter, "error", Collections.singletonMap("message", "AI 助手暂时不可用：" + e.getMessage()));
                    emitter.complete();
                } catch (Exception ignored) {
                    emitter.completeWithError(e);
                }
            }
        });
    }

    private void sendSseEvent(SseEmitter emitter, String eventName, Object payload) throws IOException {
        emitter.send(SseEmitter.event()
                .name(eventName)
                .data(objectMapper.writeValueAsString(payload), MediaType.APPLICATION_JSON));
    }

    private Map<String, Object> executeAgent(String message, List<Map<String, String>> history, Long userId) {
        long startNs = System.nanoTime();
        Map<String, Object> out = new LinkedHashMap<>();
        List<Map<String, Object>> traces = new ArrayList<>();

        if (userId == null) {
            out.put("reply", "未登录，请先登录系统。");
            out.put("traces", traces);
            out.put("mode", "unauthenticated");
            out.put("latencyMs", 0L);
            return out;
        }

        UserVO userVO = sysUserService.getLoginUserInfo(userId);
        String currentUsername = userVO != null ? userVO.getUsername() : "root";
        boolean hasPersonalData = hasUserRecords(currentUsername);

        if (llmKey != null && !llmKey.trim().isEmpty()) {
            try {
                String reply = runDeepSeekFunctionCalling(message, history, currentUsername, hasPersonalData, traces);
                out.put("reply", reply);
                out.put("traces", traces);
                out.put("mode", "deepseek_tool_calling");
                out.put("latencyMs", (System.nanoTime() - startNs) / 1_000_000L);
                return out;
            } catch (Exception e) {
                log.warn("[AiAssistant] DeepSeek Tool Calling 降级到本地工具路由: {}", e.getMessage());
            }
        }

        String localReply = runLocalToolRouter(message, currentUsername, hasPersonalData, traces);
        out.put("reply", localReply);
        out.put("traces", traces);
        out.put("mode", "local_tool_router");
        out.put("latencyMs", (System.nanoTime() - startNs) / 1_000_000L);
        return out;
    }

    // =========================================================================
    // 1. OpenAI/DeepSeek Function Calling 循环（最多 3 轮工具调用熔断）
    // =========================================================================

    private String buildSystemPrompt(String currentUsername, boolean hasPersonalData) {
        return "你是 Nocturne 睡眠健康大数据分析平台的 AI 智能诊断顾问，拥有临床睡眠医学与 CBT-I 认知行为干预背景。\n" +
                "当前登录账号：" + currentUsername + (hasPersonalData ? "（个人监测用户）" : "（平台管理员，无个人手环数据，可直接调用全量群体工具或查询指定 user_id）") + "。\n" +
                "【严格规范】\n" +
                "1. 回答任何统计数字、个人画像、模型表现或参数模拟得分前，必须先调用对应工具获取真实数据库/PMML结果，严禁编造数字；若用户只是普通打招呼，可直接简洁介绍你的分析能力，无需强行调用工具。\n" +
                "2. 按「核心结论 → 关键指标定位 → 可执行 CBT-I 建议」结构化中文 Markdown 输出（可使用标题、精简 3-5 列表格与列表），简洁完整、避免截断。";
    }

    private List<Map<String, Object>> buildInitialMessages(
            String message,
            List<Map<String, String>> history,
            String currentUsername,
            boolean hasPersonalData
    ) {
        List<Map<String, Object>> messages = new ArrayList<>();
        messages.add(kv("role", "system", "content", buildSystemPrompt(currentUsername, hasPersonalData)));
        if (history != null && !history.isEmpty()) {
            int start = Math.max(0, history.size() - MAX_HISTORY_MESSAGES);
            for (int i = start; i < history.size(); i++) {
                Map<String, String> h = history.get(i);
                messages.add(kv("role", h.get("role"), "content", h.get("content")));
            }
        }
        messages.add(kv("role", "user", "content", message));
        return messages;
    }

    private String runDeepSeekFunctionCalling(
            String message,
            List<Map<String, String>> history,
            String currentUsername,
            boolean hasPersonalData,
            List<Map<String, Object>> traces
    ) throws Exception {
        List<Map<String, Object>> messages = buildInitialMessages(message, history, currentUsername, hasPersonalData);
        List<Map<String, Object>> toolsSchema = buildToolsSchema();

        for (int round = 0; round < MAX_TOOL_ROUNDS; round++) {
            Map<String, Object> body = new HashMap<>();
            body.put("model", modelName);
            body.put("messages", messages);
            body.put("tools", toolsSchema);
            body.put("tool_choice", "auto");
            body.put("temperature", 0.3);
            body.put("max_tokens", maxTokens);

            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.setBearerAuth(llmKey.trim());

            ResponseEntity<String> response = restTemplate.postForEntity(
                    llmUrl, new HttpEntity<>(body, headers), String.class);

            JsonNode root = objectMapper.readTree(response.getBody());
            JsonNode msgNode = root.path("choices").path(0).path("message");
            JsonNode toolCalls = msgNode.path("tool_calls");

            if (toolCalls.isArray() && toolCalls.size() > 0) {
                @SuppressWarnings("unchecked")
                Map<String, Object> assistantMsg = objectMapper.convertValue(msgNode, Map.class);
                messages.add(assistantMsg);

                for (JsonNode tc : toolCalls) {
                    String callId = tc.path("id").asText();
                    String fnName = tc.path("function").path("name").asText();
                    String argsRaw = tc.path("function").path("arguments").asText("{}");
                    @SuppressWarnings("unchecked")
                    Map<String, Object> args = parseJsonArgs(argsRaw);
                    Map<String, Object> toolResult = dispatchTool(fnName, args, currentUsername, traces);
                    Map<String, Object> toolMsg = new LinkedHashMap<>();
                    toolMsg.put("role", "tool");
                    toolMsg.put("tool_call_id", callId);
                    toolMsg.put("content", objectMapper.writeValueAsString(toolResult));
                    messages.add(toolMsg);
                }
                continue;
            }

            String content = msgNode.path("content").asText("");
            if (!content.isEmpty()) {
                return content;
            }
        }

        return runLocalToolRouter(message, currentUsername, hasPersonalData, traces);
    }

    /**
     * 真流式 OpenAI/DeepSeek Function Calling：每轮均以 stream=true 接入模型，
     * 工具执行完成立即推送 event: trace，最终正文 token 到达即逐字推送 event: token。
     */
    private boolean runDeepSeekFunctionCallingStream(
            String message,
            List<Map<String, String>> history,
            String currentUsername,
            boolean hasPersonalData,
            List<Map<String, Object>> traces,
            SseEmitter emitter,
            AtomicBoolean streamedAnyToken
    ) throws Exception {
        List<Map<String, Object>> messages = buildInitialMessages(message, history, currentUsername, hasPersonalData);
        List<Map<String, Object>> toolsSchema = buildToolsSchema();

        for (int round = 0; round < MAX_TOOL_ROUNDS; round++) {
            StreamRoundResult roundResult = executeStreamingLlmRound(messages, toolsSchema, true, emitter, streamedAnyToken);
            if (roundResult.toolCalls.isEmpty()) {
                return streamedAnyToken.get() || !roundResult.content.isEmpty();
            }

            Map<String, Object> assistantMsg = new LinkedHashMap<>();
            assistantMsg.put("role", "assistant");
            assistantMsg.put("content", roundResult.content.isEmpty() ? null : roundResult.content);
            assistantMsg.put("tool_calls", roundResult.toolCalls);
            messages.add(assistantMsg);

            for (int i = 0; i < roundResult.toolCalls.size(); i++) {
                Map<String, Object> tc = roundResult.toolCalls.get(i);
                String callId = String.valueOf(tc.getOrDefault("id", "call_" + round + "_" + i));
                @SuppressWarnings("unchecked")
                Map<String, Object> fn = (Map<String, Object>) tc.get("function");
                String fnName = fn != null ? String.valueOf(fn.getOrDefault("name", "")) : "";
                String argsRaw = fn != null ? String.valueOf(fn.getOrDefault("arguments", "{}")) : "{}";

                Map<String, Object> args = parseJsonArgs(argsRaw);
                Map<String, Object> toolResult = dispatchTool(fnName, args, currentUsername, traces);
                if (!traces.isEmpty()) {
                    sendSseEvent(emitter, "trace", traces.get(traces.size() - 1));
                }
                Map<String, Object> toolMsg = new LinkedHashMap<>();
                toolMsg.put("role", "tool");
                toolMsg.put("tool_call_id", callId);
                toolMsg.put("content", objectMapper.writeValueAsString(toolResult));
                messages.add(toolMsg);
            }
        }

        // 触发最大工具轮数熔断后，禁用 tools 并真流式生成最终回答
        StreamRoundResult finalResult = executeStreamingLlmRound(messages, toolsSchema, false, emitter, streamedAnyToken);
        return streamedAnyToken.get() || !finalResult.content.isEmpty();
    }

    private StreamRoundResult executeStreamingLlmRound(
            List<Map<String, Object>> messages,
            List<Map<String, Object>> toolsSchema,
            boolean includeTools,
            SseEmitter emitter,
            AtomicBoolean streamedAnyToken
    ) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", modelName);
        body.put("messages", messages);
        body.put("temperature", 0.3);
        body.put("max_tokens", maxTokens);
        body.put("stream", true);
        if (includeTools) {
            body.put("tools", toolsSchema);
            body.put("tool_choice", "auto");
        }

        URL url = new URL(llmUrl);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/json");
        conn.setRequestProperty("Authorization", "Bearer " + llmKey.trim());
        conn.setRequestProperty("Accept", "text/event-stream");
        conn.setRequestProperty("Accept-Encoding", "identity");
        conn.setDoOutput(true);
        conn.setConnectTimeout(Math.max(connectTimeoutMs, 10_000));
        conn.setReadTimeout(Math.max(readTimeoutMs, 90_000));

        try (OutputStream os = conn.getOutputStream()) {
            os.write(objectMapper.writeValueAsBytes(body));
            os.flush();
        }

        int statusCode = conn.getResponseCode();
        if (statusCode < 200 || statusCode >= 300) {
            String errText = readSmallBody(conn.getErrorStream());
            throw new IOException("LLM HTTP " + statusCode + ": " + errText);
        }

        try (BufferedReader br = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
            return consumeOpenAiSseStream(br, objectMapper, token -> {
                streamedAnyToken.set(true);
                try {
                    sendSseEvent(emitter, "token", Collections.singletonMap("delta", token));
                } catch (IOException ioEx) {
                    throw new RuntimeException(ioEx);
                }
            });
        } finally {
            conn.disconnect();
        }
    }

    public static final class StreamRoundResult {
        public final String content;
        public final List<Map<String, Object>> toolCalls;

        public StreamRoundResult(String content, List<Map<String, Object>> toolCalls) {
            this.content = content;
            this.toolCalls = toolCalls;
        }
    }

    public static StreamRoundResult consumeOpenAiSseStream(
            BufferedReader reader,
            ObjectMapper mapper,
            Consumer<String> onToken
    ) throws IOException {
        StringBuilder contentBuilder = new StringBuilder();
        TreeMap<Integer, Map<String, Object>> toolCallsByIdx = new TreeMap<>();
        String line;

        while ((line = reader.readLine()) != null) {
            String trimmed = line.trim();
            if (!trimmed.startsWith("data:")) {
                continue;
            }
            String payload = trimmed.substring(5).trim();
            if (payload.isEmpty()) {
                continue;
            }
            if ("[DONE]".equals(payload)) {
                break;
            }
            JsonNode evt;
            try {
                evt = mapper.readTree(payload);
            } catch (Exception ignored) {
                continue;
            }
            JsonNode choices = evt.path("choices");
            if (!choices.isArray() || choices.size() == 0) {
                continue;
            }
            JsonNode delta = choices.get(0).path("delta");

            JsonNode tcDeltas = delta.path("tool_calls");
            if (tcDeltas.isArray()) {
                for (JsonNode tcDelta : tcDeltas) {
                    int idx = tcDelta.path("index").asInt(0);
                    Map<String, Object> entry = toolCallsByIdx.computeIfAbsent(idx, k -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("id", "");
                        m.put("type", "function");
                        Map<String, Object> fn = new LinkedHashMap<>();
                        fn.put("name", "");
                        fn.put("arguments", "");
                        m.put("function", fn);
                        return m;
                    });
                    if (tcDelta.hasNonNull("id") && !tcDelta.path("id").asText().isEmpty()) {
                        entry.put("id", tcDelta.path("id").asText());
                    }
                    if (tcDelta.hasNonNull("type") && !tcDelta.path("type").asText().isEmpty()) {
                        entry.put("type", tcDelta.path("type").asText());
                    }
                    JsonNode fnDelta = tcDelta.path("function");
                    if (fnDelta.isObject()) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> fn = (Map<String, Object>) entry.get("function");
                        if (fnDelta.hasNonNull("name")) {
                            fn.put("name", String.valueOf(fn.get("name")) + fnDelta.path("name").asText(""));
                        }
                        if (fnDelta.hasNonNull("arguments")) {
                            fn.put("arguments", String.valueOf(fn.get("arguments")) + fnDelta.path("arguments").asText(""));
                        }
                    }
                }
            }

            if (delta.hasNonNull("content")) {
                String token = delta.path("content").asText("");
                if (!token.isEmpty()) {
                    contentBuilder.append(token);
                    if (onToken != null) {
                        onToken.accept(token);
                    }
                }
            }
        }

        List<Map<String, Object>> assembledToolCalls = new ArrayList<>();
        int fallbackIdx = 0;
        for (Map<String, Object> tc : toolCallsByIdx.values()) {
            @SuppressWarnings("unchecked")
            Map<String, Object> fn = (Map<String, Object>) tc.get("function");
            String name = fn != null ? String.valueOf(fn.getOrDefault("name", "")).trim() : "";
            if (!name.isEmpty()) {
                if (String.valueOf(tc.getOrDefault("id", "")).isEmpty()) {
                    tc.put("id", "call_stream_" + fallbackIdx);
                }
                assembledToolCalls.add(tc);
            }
            fallbackIdx++;
        }
        return new StreamRoundResult(contentBuilder.toString(), assembledToolCalls);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> parseJsonArgs(String argsRaw) {
        if (argsRaw == null || argsRaw.trim().isEmpty()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(argsRaw, Map.class);
        } catch (Exception ignored) {
            return Collections.emptyMap();
        }
    }

    private String readSmallBody(InputStream in) {
        if (in == null) return "";
        try (BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null && sb.length() < 400) {
                sb.append(line);
            }
            return sb.toString();
        } catch (IOException ignored) {
            return "";
        }
    }

    // =========================================================================
    // 2. 本地工具路由引擎（无 API Key 或网络降级时同样基于真实 MySQL + PMML 回复）
    // =========================================================================

    private String runLocalToolRouter(
            String message,
            String currentUsername,
            boolean hasPersonalData,
            List<Map<String, Object>> traces
    ) {
        String lower = message == null ? "" : message.trim().toLowerCase();
        if (lower.equals("你好") || lower.equals("您好") || lower.equals("hi") || lower.equals("hello")
                || lower.equals("你是谁") || lower.equals("你能做什么")) {
            return "你好！我是 **Nocturne AI 睡眠健康诊断助手**。\n\n" +
                    "我可以按需查询 MySQL 数仓与调用 JPMML 随机森林模型，协助你：\n" +
                    "- **全量人群风险洞察**：分析 19,962 条监测样本与 3 类人群聚类画像\n" +
                    "- **指定用户诊断**：输入如 `查询 user_00332 的睡眠画像` 获取个人指标与 CBT-I 建议\n" +
                    "- **PMML 参数模拟预测**：模拟降低压力、减少睡前屏幕后的预期睡眠得分";
        }
        StringBuilder sb = new StringBuilder();

        // 1) 检查是否要求 PMML 模拟预测
        boolean asksPredict = lower.contains("预测") || lower.contains("pmml") || lower.contains("模拟")
                || lower.contains("如果") || lower.contains("降至") || lower.contains("提高到");
        if (asksPredict) {
            Map<String, Object> predArgs = parsePredictArgs(message);
            Map<String, Object> predRes = dispatchTool("predict_sleep_score_pmml", predArgs, currentUsername, traces);
            if (Boolean.TRUE.equals(predRes.get("success"))) {
                sb.append("### PMML 实时模拟预测结果\n")
                        .append("- **预测睡眠得分**：**").append(predRes.get("predictedSleepScore")).append(" 分**")
                        .append("（模型：`").append(predRes.get("modelName")).append("`）\n")
                        .append("- **输入关键参数**：日间压力 `").append(predArgs.get("stress_score"))
                        .append("`、睡前屏幕 `").append(predArgs.get("screen_time_before_bed_min"))
                        .append(" 分钟`、咖啡因 `").append(predArgs.get("caffeine_mg"))
                        .append(" mg`、日步数 `").append(predArgs.get("step_count_day")).append(" 步`\n\n");
            }
        }

        // 2) 检查是否指定某个 user_id 或当前登录账号有个人记录
        Matcher m = USER_ID_PATTERN.matcher(message != null ? message : "");
        String targetUserId = m.find() ? m.group(1).toLowerCase() : (hasPersonalData ? currentUsername : null);

        if (targetUserId != null && !lower.contains("全量") && !lower.contains("群体") && !lower.contains("大盘")) {
            Map<String, Object> profile = dispatchTool(
                    "get_user_sleep_profile", Collections.<String, Object>singletonMap("user_id", targetUserId), currentUsername, traces);
            if (Boolean.TRUE.equals(profile.get("found"))) {
                sb.append("### 用户 `").append(targetUserId).append("` 睡眠监测诊断\n")
                        .append("- **基础画像**：").append(profile.get("genderZh")).append("，")
                        .append(profile.get("age")).append(" 岁，BMI `").append(profile.get("bmi"))
                        .append("`，区域：").append(profile.get("region")).append("（监测 ")
                        .append(profile.get("recordCount")).append(" 条）\n")
                        .append("- **核心指标**：均分 **").append(profile.get("avgScore")).append(" 分**，平均时长 **")
                        .append(profile.get("avgHours")).append(" 小时**，睡眠效率 **").append(profile.get("avgEfficiency"))
                        .append("%**，入睡潜伏期 `").append(profile.get("avgLatency")).append(" 分钟`\n")
                        .append("- **风险信号**：日间压力 `").append(profile.get("avgStress"))
                        .append("`，最低血氧 `").append(profile.get("avgSpo2"))
                        .append("%`，打鼾 `").append(profile.get("avgSnore"))
                        .append(" 次/晚`，呼吸暂停风险 `").append(profile.get("avgApnea")).append("`\n\n")
                        .append("### CBT-I 干预建议\n")
                        .append(buildTargetedAdvice(
                                toDouble(profile.get("avgStress"), 35),
                                toDouble(profile.get("avgLatency"), 10),
                                toDouble(profile.get("avgSpo2"), 96),
                                toDouble(profile.get("avgScreen"), 55),
                                toDouble(profile.get("avgCaffeine"), 80)
                        ));
                return sb.toString();
            }
        }

        // 3) 管理员 / 群体概览 / 通用科普问题：调用全量数仓统计工具
        Map<String, Object> cohort = dispatchTool("get_cohort_sleep_overview", Collections.emptyMap(), currentUsername, traces);
        sb.append("### Nocturne 全量人群睡眠洞察（").append(cohort.get("totalRecords")).append(" 条真实记录）\n")
                .append("- **大盘基线**：平均睡眠得分 **").append(cohort.get("avgScore")).append(" 分**，平均时长 **")
                .append(cohort.get("avgHours")).append(" 小时**，平均效率 **").append(cohort.get("avgEfficiency"))
                .append("%**，失眠样本占比 **").append(cohort.get("insomniaPct")).append("%**，高危呼吸暂停（≥30）共 **")
                .append(cohort.get("highApneaCnt")).append(" 条**\n")
                .append("- **模型归因**：随机森林（`RMSE=").append(cohort.get("rmse")).append("`，`R²=")
                .append(cohort.get("r2")).append("`）显示核心负相关因子为 **").append(cohort.get("topFeature"))
                .append("**（权重 **").append(cohort.get("topFeaturePct")).append("%**）\n");

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> clusters = (List<Map<String, Object>>) cohort.getOrDefault("clusters", Collections.emptyList());
        if (!clusters.isEmpty()) {
            sb.append("- **人群分层**：");
            List<String> parts = new ArrayList<>();
            for (Map<String, Object> c : clusters) {
                parts.add("簇" + c.get("clusterId") + "（" + c.get("userCnt") + "人，均分 " + c.get("avgSleepScore")
                        + "，压力 " + c.get("avgStressScore") + "，失眠率 " + c.get("insomniaRatio") + "%）");
            }
            sb.append(String.join("；", parts)).append("\n");
        }

        sb.append("\n### 针对性行动建议\n");
        if (lower.contains("打鼾") || lower.contains("血氧") || lower.contains("呼吸暂停")) {
            sb.append("1. 夜间最低血氧低于 `94%` 且呼吸暂停风险 `≥30` 的高危样本应优先排查阻塞性睡眠呼吸暂停（OSA），建议临床多导睡眠图（PSG）评估。\n")
                    .append("2. 行为上采用侧卧睡姿、睡前 3 小时戒酒、管理 BMI，可明显降低气道塌陷与打鼾频率。\n");
        } else if (lower.contains("咖啡因") || lower.contains("屏幕")) {
            sb.append("1. 建议下午 14:00 后限制咖啡因摄入（≤100mg/日），避免腺苷受体被阻断导致深睡压缩。\n")
                    .append("2. 睡前 45–60 分钟开启低蓝光/无屏过渡期，配合固定起床时间强化昼夜节律。\n");
        } else {
            sb.append("1. **首要抓手（降压）**：当前数据中压力负荷是睡眠得分的第一驱动因子，建议睡前 15 分钟做 4-7-8 腹式呼吸或渐进式肌肉放松。\n")
                    .append("2. **CBT-I 节律固化**：固定每日起床时间（周末波动 ≤30 分钟），卧室保持 `18–22℃` 与低噪音环境；如需定向分析个人，可直接提问如 `查询 user_00332 的睡眠画像`。");
        }
        return sb.toString();
    }

    // =========================================================================
    // 3. 真实业务工具分发与实现
    // =========================================================================

    private Map<String, Object> dispatchTool(
            String toolName,
            Map<String, Object> args,
            String currentUsername,
            List<Map<String, Object>> traces
    ) {
        long t0 = System.nanoTime();
        Map<String, Object> result;
        String label;
        switch (toolName) {
            case "get_cohort_sleep_overview":
                label = "全量人群统计";
                result = toolGetCohortOverview();
                break;
            case "get_user_sleep_profile":
                String uid = args != null && args.get("user_id") != null
                        ? String.valueOf(args.get("user_id")).trim()
                        : currentUsername;
                label = "用户画像(" + uid + ")";
                result = toolGetUserProfile(uid);
                break;
            case "predict_sleep_score_pmml":
                label = "PMML 实时预测";
                result = toolPredictPmml(args);
                break;
            default:
                label = toolName;
                result = Collections.<String, Object>singletonMap("error", "未知工具: " + toolName);
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - t0) / 1_000_000L);
        Map<String, Object> traceItem = new LinkedHashMap<>();
        traceItem.put("tool", toolName);
        traceItem.put("label", label);
        traceItem.put("latencyMs", elapsedMs);
        traces.add(traceItem);
        return result;
    }

    private Map<String, Object> toolGetCohortOverview() {
        Map<String, Object> out = new LinkedHashMap<>();
        Map<String, Object> agg = jdbcTemplate.queryForMap(
                "SELECT COUNT(1) AS totalRecords, " +
                        "ROUND(AVG(sleep_score), 1) AS avgScore, " +
                        "ROUND(AVG(sleep_duration_minutes)/60.0, 2) AS avgHours, " +
                        "ROUND(AVG(sleep_efficiency_pct), 1) AS avgEfficiency, " +
                        "ROUND(AVG(insomnia_flag)*100.0, 2) AS insomniaPct, " +
                        "SUM(CASE WHEN apnea_risk_score >= 30 THEN 1 ELSE 0 END) AS highApneaCnt " +
                        "FROM dwd_sleep_detail"
        );
        out.putAll(agg);

        List<Map<String, Object>> metrics = jdbcTemplate.queryForList(
                "SELECT rmse, r2 FROM ads_model_metrics ORDER BY id DESC LIMIT 1");
        if (!metrics.isEmpty()) {
            out.put("rmse", metrics.get(0).get("rmse"));
            out.put("r2", metrics.get(0).get("r2"));
        }

        List<Map<String, Object>> topFeat = jdbcTemplate.queryForList(
                "SELECT feature_name, importance_pct FROM ads_feature_importance ORDER BY importance_pct DESC LIMIT 1");
        if (!topFeat.isEmpty()) {
            out.put("topFeature", topFeat.get(0).get("feature_name"));
            out.put("topFeaturePct", topFeat.get(0).get("importance_pct"));
        }

        List<Map<String, Object>> clusters = jdbcTemplate.queryForList(
                "SELECT cluster_id AS clusterId, user_cnt AS userCnt, avg_sleep_score AS avgSleepScore, " +
                        "avg_stress_score AS avgStressScore, insomnia_ratio AS insomniaRatio " +
                        "FROM ads_cluster_profile ORDER BY cluster_id");
        out.put("clusters", clusters);
        return out;
    }

    private Map<String, Object> toolGetUserProfile(String sleepUserId) {
        Map<String, Object> out = new LinkedHashMap<>();
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                "SELECT COUNT(1) AS recordCount, " +
                        "MAX(age) AS age, MAX(gender) AS gender, ROUND(AVG(bmi), 1) AS bmi, " +
                        "MAX(region) AS region, MAX(device_model) AS deviceModel, " +
                        "ROUND(AVG(sleep_score), 1) AS avgScore, " +
                        "ROUND(AVG(sleep_duration_minutes)/60.0, 1) AS avgHours, " +
                        "ROUND(AVG(sleep_efficiency_pct), 1) AS avgEfficiency, " +
                        "ROUND(AVG(sleep_latency_minutes), 1) AS avgLatency, " +
                        "ROUND(AVG(spo2_min_pct), 1) AS avgSpo2, " +
                        "ROUND(AVG(snore_events), 1) AS avgSnore, " +
                        "ROUND(AVG(apnea_risk_score), 1) AS avgApnea, " +
                        "ROUND(AVG(stress_score), 1) AS avgStress, " +
                        "ROUND(AVG(caffeine_mg), 1) AS avgCaffeine, " +
                        "ROUND(AVG(screen_time_before_bed_min), 1) AS avgScreen " +
                        "FROM dwd_sleep_detail WHERE user_id = ?",
                sleepUserId
        );
        if (rows.isEmpty() || rows.get(0).get("avgScore") == null) {
            out.put("found", false);
            out.put("user_id", sleepUserId);
            return out;
        }
        Map<String, Object> r = rows.get(0);
        out.put("found", true);
        out.put("user_id", sleepUserId);
        out.putAll(r);
        String g = r.get("gender") != null ? String.valueOf(r.get("gender")) : "";
        out.put("genderZh", "female".equalsIgnoreCase(g) ? "女性" : ("male".equalsIgnoreCase(g) ? "男性" : "未知"));
        return out;
    }

    private Map<String, Object> toolPredictPmml(Map<String, Object> args) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (predictionService == null) {
            out.put("success", false);
            out.put("error", "PMML 预测服务未就绪");
            return out;
        }
        try {
            PredictRequest req = new PredictRequest();
            req.setStepCountDay(toDouble(args.get("step_count_day"), 6000));
            req.setCaffeineMg(toDouble(args.get("caffeine_mg"), 80));
            req.setAlcoholUnits(toDouble(args.get("alcohol_units"), 0.5));
            req.setScreenTimeBeforeBedMin(toDouble(args.get("screen_time_before_bed_min"), 50));
            req.setStressScore(toDouble(args.get("stress_score"), 35));
            req.setActivityBeforeBedMin(toDouble(args.get("activity_before_bed_min"), 20));
            req.setRoomTemperatureC(toDouble(args.get("room_temperature_c"), 22));
            req.setAmbientNoiseDb(toDouble(args.get("ambient_noise_db"), 32));
            req.setBedtimeConsistencyStdMin(toDouble(args.get("bedtime_consistency_std_min"), 30));
            req.setNapDurationMinutes(toDouble(args.get("nap_duration_minutes"), 5));
            req.setAge(toDouble(args.get("age"), 35));
            req.setBmi(toDouble(args.get("bmi"), 23));

            PredictResponse resp = predictionService.predict(req);
            out.put("success", true);
            out.put("predictedSleepScore", resp.getPredictedSleepScore());
            out.put("modelName", resp.getModelName());
            return out;
        } catch (Exception e) {
            out.put("success", false);
            out.put("error", e.getMessage());
            return out;
        }
    }

    private Map<String, Object> parsePredictArgs(String message) {
        Map<String, Object> args = new LinkedHashMap<>();
        args.put("stress_score", extractNumber(STRESS_PATTERN, message, 25.0));
        args.put("screen_time_before_bed_min", extractNumber(SCREEN_PATTERN, message, 30.0));
        args.put("caffeine_mg", extractNumber(CAFFEINE_PATTERN, message, 60.0));
        args.put("step_count_day", extractNumber(STEPS_PATTERN, message, 8000.0));
        return args;
    }

    private double extractNumber(Pattern pattern, String text, double fallback) {
        if (text == null) return fallback;
        Matcher m = pattern.matcher(text);
        if (m.find()) {
            try {
                return Double.parseDouble(m.group(1));
            } catch (NumberFormatException ignored) {}
        }
        return fallback;
    }

    private boolean hasUserRecords(String username) {
        if (username == null || username.trim().isEmpty()) return false;
        Integer cnt = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM dwd_sleep_detail WHERE user_id = ?",
                Integer.class,
                username.trim()
        );
        return cnt != null && cnt > 0;
    }

    private String buildTargetedAdvice(double stress, double latency, double spo2, double screen, double caffeine) {
        StringBuilder s = new StringBuilder();
        if (stress >= 40) {
            s.append("1. **压力负荷偏高（`").append(stress).append("`）**：这是影响睡眠得分的最强负向因子，建议睡前安排 15 分钟减压放松并拆分晚间待办事项。\n");
        } else {
            s.append("1. **压力控制良好（`").append(stress).append("`）**：继续保持当前日间节律与放松习惯。\n");
        }
        if (spo2 < 94.0) {
            s.append("2. **夜间最低血氧偏低（`").append(spo2).append("%`）**：建议调整为侧卧睡姿并避免晚间饮酒，持续偏低建议做 PSG 筛查。\n");
        } else if (latency > 20.0) {
            s.append("2. **入睡潜伏期偏长（`").append(latency).append(" 分钟`）**：建议执行 CBT-I 刺激控制，躺床超 20 分钟未睡即离床阅读，切勿盯表焦虑。\n");
        } else {
            s.append("2. **入睡与血氧状态平稳**：维持 `18–22℃` 卧室环境，保持每日固定起床时间。\n");
        }
        if (screen > 60 || caffeine > 120) {
            s.append("3. **睡前行为微调**：当前睡前屏幕 `").append(screen).append(" 分钟`、咖啡因 `").append(caffeine)
                    .append(" mg`，建议睡前 1 小时远离屏幕且 14:00 后减少咖啡因。");
        } else {
            s.append("3. **生活方式良好**：可结合「诊断预测」页滑块模拟不同压力值下的得分提升空间。");
        }
        return s.toString();
    }

    private double toDouble(Object val, double fallback) {
        if (val == null) return fallback;
        if (val instanceof Number) return ((Number) val).doubleValue();
        try {
            return Double.parseDouble(String.valueOf(val));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private Map<String, Object> kv(Object... pairs) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i + 1 < pairs.length; i += 2) {
            map.put(String.valueOf(pairs[i]), pairs[i + 1]);
        }
        return map;
    }

    private List<Map<String, Object>> buildToolsSchema() {
        Map<String, Object> t1 = kv(
                "type", "function",
                "function", kv(
                        "name", "get_cohort_sleep_overview",
                        "description", "查询全量 19,962 条睡眠监测样本的大盘均值、高危呼吸暂停人数、随机森林模型评估指标及 3 类人群聚类画像。",
                        "parameters", kv("type", "object", "properties", Collections.emptyMap())
                )
        );
        Map<String, Object> t2 = kv(
                "type", "function",
                "function", kv(
                        "name", "get_user_sleep_profile",
                        "description", "按 user_id（如 user_00332）查询特定用户在 MySQL 中的真实睡眠得分、血氧、压力、打鼾与生活习惯均值。",
                        "parameters", kv(
                                "type", "object",
                                "properties", kv(
                                        "user_id", kv("type", "string", "description", "用户ID，例如 user_00332")
                                ),
                                "required", Collections.singletonList("user_id")
                        )
                )
        );
        Map<String, Object> t3 = kv(
                "type", "function",
                "function", kv(
                        "name", "predict_sleep_score_pmml",
                        "description", "调用后端 JPMML RandomForestRegressor 模型，根据压力、屏幕时长、咖啡因、步数等参数实时预测睡眠得分。",
                        "parameters", kv(
                                "type", "object",
                                "properties", kv(
                                        "stress_score", kv("type", "number", "description", "日间压力值 (0-100)"),
                                        "screen_time_before_bed_min", kv("type", "number", "description", "睡前屏幕时间 (分钟)"),
                                        "caffeine_mg", kv("type", "number", "description", "咖啡因摄入 (mg)"),
                                        "step_count_day", kv("type", "number", "description", "日间步数")
                                )
                        )
                )
        );
        return Arrays.asList(t1, t2, t3);
    }
}
