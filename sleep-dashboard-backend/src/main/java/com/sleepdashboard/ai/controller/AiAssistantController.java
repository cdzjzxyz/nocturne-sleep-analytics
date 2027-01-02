package com.sleepdashboard.ai.controller;

import com.sleepdashboard.ai.service.AiAssistantService;
import com.sleepdashboard.auth.util.UserContext;
import com.sleepdashboard.common.Result;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import javax.servlet.http.HttpServletResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Tag(name = "AI智能助手接口")
@RestController
@RequestMapping("/api/ai")
public class AiAssistantController {

    @Autowired
    private AiAssistantService aiAssistantService;

    @PostMapping("/chat")
    public Result<String> chat(@RequestBody Map<String, Object> params) {
        String message = extractMessage(params);
        if (message.isEmpty()) {
            return Result.error(400, "提问内容不能为空");
        }
        List<Map<String, String>> history = extractHistory(params);
        try {
            String answer = aiAssistantService.chat(message, history);
            return Result.success(answer);
        } catch (Exception e) {
            return Result.error(500, "AI助手暂时不可用: " + e.getMessage());
        }
    }

    @PostMapping(value = "/chat/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chatStream(@RequestBody Map<String, Object> params, HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("X-Accel-Buffering", "no");
        String message = extractMessage(params);
        List<Map<String, String>> history = extractHistory(params);
        Long userId = UserContext.getUserId();
        SseEmitter emitter = new SseEmitter(120_000L);
        aiAssistantService.streamChat(message, history, userId, emitter);
        return emitter;
    }

    private String extractMessage(Map<String, Object> params) {
        return params != null && params.get("message") != null
                ? String.valueOf(params.get("message")).trim()
                : "";
    }

    private List<Map<String, String>> extractHistory(Map<String, Object> params) {
        List<Map<String, String>> history = new ArrayList<>();
        Object historyObj = params != null ? params.get("history") : null;
        if (historyObj instanceof List<?>) {
            for (Object item : (List<?>) historyObj) {
                if (item instanceof Map<?, ?>) {
                    Map<?, ?> h = (Map<?, ?>) item;
                    String role = h.get("role") != null ? String.valueOf(h.get("role")) : "";
                    String content = h.get("content") != null ? String.valueOf(h.get("content")) : "";
                    if (("user".equals(role) || "assistant".equals(role)) && !content.trim().isEmpty()) {
                        Map<String, String> entry = new java.util.HashMap<>();
                        entry.put("role", role);
                        entry.put("content", content);
                        history.add(entry);
                    }
                }
            }
        }
        return history;
    }
}
