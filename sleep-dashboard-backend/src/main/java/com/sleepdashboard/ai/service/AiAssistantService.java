package com.sleepdashboard.ai.service;

import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

public interface AiAssistantService {
    String chat(String message);

    String chat(String message, List<Map<String, String>> history);

    Map<String, Object> chatWithTrace(String message, List<Map<String, String>> history);

    void streamChat(String message, List<Map<String, String>> history, Long userId, SseEmitter emitter);
}
