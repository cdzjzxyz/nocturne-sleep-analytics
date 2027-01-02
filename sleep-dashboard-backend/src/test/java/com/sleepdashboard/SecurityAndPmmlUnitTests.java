package com.sleepdashboard;

import com.auth0.jwt.interfaces.DecodedJWT;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sleepdashboard.ai.service.impl.AiAssistantServiceImpl;
import com.sleepdashboard.auth.util.JwtUtil;
import com.sleepdashboard.auth.util.PasswordUtil;
import com.sleepdashboard.config.PmmlConfig;
import com.sleepdashboard.prediction.dto.PredictRequest;
import com.sleepdashboard.prediction.dto.PredictResponse;
import com.sleepdashboard.prediction.service.PredictionService;
import com.sleepdashboard.realtime.controller.RealtimeController;
import org.jpmml.evaluator.Evaluator;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.BufferedReader;
import java.io.StringReader;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SecurityAndPmmlUnitTests {

    @Test
    void testPbkdf2HashingAndVerification() {
        String h1 = PasswordUtil.hashPassword("SleepPass2026!");
        String h2 = PasswordUtil.hashPassword("SleepPass2026!");
        assertTrue(PasswordUtil.isPbkdf2Hash(h1));
        assertNotEquals(h1, h2, "Random salt should yield distinct hashes");
        assertTrue(PasswordUtil.verifyPbkdf2("SleepPass2026!", h1));
        assertTrue(PasswordUtil.verifyPbkdf2("SleepPass2026!", h2));
        assertFalse(PasswordUtil.verifyPbkdf2("WrongPass!", h1));
    }

    @Test
    void testJwtCreationValidationAndTamperRejection() {
        String token = JwtUtil.createToken(1L, "root");
        assertNotNull(token);
        DecodedJWT decoded = JwtUtil.verifyToken(token);
        assertNotNull(decoded);
        assertEquals(Long.valueOf(1L), JwtUtil.getUserId(decoded));
        assertEquals("root", JwtUtil.getUsername(decoded));

        String tampered = token.substring(0, token.length() - 2) + "xx";
        assertNull(JwtUtil.verifyToken(tampered));
        assertNull(JwtUtil.verifyToken("not.a.jwt"));
    }

    @Test
    void testPmmlModelLoadsAndRespondsToStressDirection() {
        PmmlConfig config = new PmmlConfig();
        ReflectionTestUtils.setField(config, "pmmlModelPath", "classpath:models/sleep_score_rf.pmml");
        Evaluator evaluator = config.sleepScoreEvaluator();
        assertNotNull(evaluator, "PMML evaluator must load from classpath:models/sleep_score_rf.pmml");

        PredictionService service = new PredictionService();
        ReflectionTestUtils.setField(service, "sleepScoreEvaluator", evaluator);

        PredictRequest lowStress = buildRequest(15.0);
        PredictRequest highStress = buildRequest(85.0);

        PredictResponse lowResp = service.predict(lowStress);
        PredictResponse highResp = service.predict(highStress);

        assertEquals("RandomForestRegressor", lowResp.getModelName());
        assertTrue(lowResp.getPredictedSleepScore() >= 30.0 && lowResp.getPredictedSleepScore() <= 85.0);
        assertTrue(highResp.getPredictedSleepScore() >= 30.0 && highResp.getPredictedSleepScore() <= 85.0);
        assertTrue(
                lowResp.getPredictedSleepScore() > highResp.getPredictedSleepScore(),
                "Lower stress should predict a higher sleep score than high stress"
        );
    }

    @Test
    void testOpenAiCompatibleLlmUrlNormalization() {
        assertEquals(
                "https://api.deepseek.com/chat/completions",
                AiAssistantServiceImpl.normalizeChatCompletionsUrl("https://api.deepseek.com")
        );
        assertEquals(
                "https://api.siliconflow.cn/v1/chat/completions",
                AiAssistantServiceImpl.normalizeChatCompletionsUrl("https://api.siliconflow.cn/v1/")
        );
        assertEquals(
                "https://api.deepseek.com/chat/completions",
                AiAssistantServiceImpl.normalizeChatCompletionsUrl("https://api.deepseek.com/chat/completions")
        );
    }

    @Test
    void testOpenAiSseStreamAccumulatorHandlesToolCallsAndTokens() throws Exception {
        ObjectMapper mapper = new ObjectMapper();

        String toolStream =
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_abc\",\"type\":\"function\",\"function\":{\"name\":\"get_user_sleep_profile\",\"arguments\":\"\"}}]}}]}\n" +
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"user_id\\\":\\\"user_00332\\\"}\"}}]}}]}\n" +
                "data: [DONE]\n";
        List<String> noTokens = new ArrayList<>();
        AiAssistantServiceImpl.StreamRoundResult toolRound = AiAssistantServiceImpl.consumeOpenAiSseStream(
                new BufferedReader(new StringReader(toolStream)), mapper, noTokens::add);
        assertTrue(noTokens.isEmpty());
        assertEquals(1, toolRound.toolCalls.size());
        assertEquals("call_abc", toolRound.toolCalls.get(0).get("id"));
        @SuppressWarnings("unchecked")
        Map<String, Object> fn = (Map<String, Object>) toolRound.toolCalls.get(0).get("function");
        assertEquals("get_user_sleep_profile", fn.get("name"));
        assertEquals("{\"user_id\":\"user_00332\"}", fn.get("arguments"));

        String contentStream =
                "data: {\"choices\":[{\"delta\":{\"content\":\"### 睡眠诊断\\n\"}}]}\n" +
                "data: {\"choices\":[{\"delta\":{\"content\":\"| 指标 | 数值 |\\n\"}}]}\n" +
                "data: [DONE]\n";
        List<String> streamedTokens = new ArrayList<>();
        AiAssistantServiceImpl.StreamRoundResult contentRound = AiAssistantServiceImpl.consumeOpenAiSseStream(
                new BufferedReader(new StringReader(contentStream)), mapper, streamedTokens::add);
        assertTrue(contentRound.toolCalls.isEmpty());
        assertEquals(2, streamedTokens.size());
        assertEquals("### 睡眠诊断\n", streamedTokens.get(0));
        assertEquals("| 指标 | 数值 |\n", streamedTokens.get(1));
        assertEquals("### 睡眠诊断\n| 指标 | 数值 |\n", contentRound.content);
    }

    @Test
    void testRealtimeOverviewLoadsSnapshotAndHonestEngineLabel() {
        Path reportPath = Paths.get("../realtime/benchmark_report.json");
        Map<String, Object> overview = RealtimeController.loadOverview(reportPath, "http://127.0.0.1:1/ping");
        assertEquals(Boolean.TRUE, overview.get("report_loaded"));
        assertEquals(Boolean.FALSE, overview.get("clickhouse_connected"));
        assertEquals("python_reference_pipeline", overview.get("engine"));
        assertTrue(((Number) overview.get("total_events_in")).longValue() > 0);
        assertTrue(((Number) overview.get("cep_critical_alerts")).longValue() > 0);
        assertTrue(((Number) overview.get("lookup_cache_hit_rate_pct")).doubleValue() > 0.0);

        Map<String, Object> fallback = RealtimeController.loadOverview(Paths.get("nonexistent_report.json"), "http://127.0.0.1:1/ping");
        assertEquals(Boolean.FALSE, fallback.get("report_loaded"));
        assertEquals("python_reference_pipeline", fallback.get("engine"));
        assertEquals(0, fallback.get("total_events_in"));
    }

    private PredictRequest buildRequest(double stressScore) {
        PredictRequest req = new PredictRequest();
        req.setStepCountDay(6500.0);
        req.setCaffeineMg(80.0);
        req.setAlcoholUnits(0.5);
        req.setScreenTimeBeforeBedMin(45.0);
        req.setStressScore(stressScore);
        req.setActivityBeforeBedMin(20.0);
        req.setRoomTemperatureC(21.5);
        req.setAmbientNoiseDb(32.0);
        req.setBedtimeConsistencyStdMin(25.0);
        req.setNapDurationMinutes(5.0);
        req.setAge(35.0);
        req.setBmi(22.5);
        return req;
    }
}
