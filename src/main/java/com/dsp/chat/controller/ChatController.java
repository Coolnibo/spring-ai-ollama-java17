package com.dsp.chat.controller;

import com.dsp.chat.dto.ChatQuery;
import com.dsp.chat.utils.PromptLoader;
import org.springframework.ai.chat.messages.SystemMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.ollama.OllamaChatModel;
import org.springframework.ai.ollama.api.OllamaChatOptions;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import reactor.core.Disposable;

import java.io.IOException;
import java.util.List;

import cn.hutool.core.date.StopWatch;

import java.util.concurrent.atomic.AtomicBoolean;

@RestController
public class ChatController {

    private final OllamaChatModel chatModel;

    private final PromptLoader promptLoader;

    public ChatController(OllamaChatModel chatModel, PromptLoader promptLoader) {
        this.chatModel = chatModel;
        this.promptLoader = promptLoader;
    }


    /**
     * 接收 JSON：{"id":1,"message":"你好"}，将 message 发给 Ollama，以 SSE 流式返回模型增量文本。
     */
    @PostMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chat(@RequestBody ChatQuery query) {

        StopWatch stopWatchByChat = new StopWatch("chat接口");

        SseEmitter emitter = new SseEmitter(600_000L);

        if (query.getMessage() == null || query.getMessage().isBlank()) {
            emitter.completeWithError(new IllegalArgumentException("message is required"));
            return emitter;
        }

        // === 1. 加载 Prompt ===
        stopWatchByChat.start("加载Prompt");
        String systemText = promptLoader.getSystemPrompt();
        stopWatchByChat.stop();
        System.out.println("[TIME] 加载Prompt耗时: " + stopWatchByChat.getLastTaskTimeMillis() + " ms");

        // === 2. 构建 Prompt ===
        stopWatchByChat.start("构建Prompt");
        Prompt prompt = new Prompt(
                List.of(
                        new SystemMessage(systemText),
                        new UserMessage(query.getMessage())
                ),
                OllamaChatOptions.builder().disableThinking().build()
        );
        stopWatchByChat.stop();
        System.out.println("[TIME] 加载Prompt耗时: " + stopWatchByChat.getLastTaskTimeMillis() + " ms");

        StringBuilder chunkBuffer = new StringBuilder();

        long streamStart = System.currentTimeMillis();
        AtomicBoolean firstToken = new AtomicBoolean(true);

        System.out.println("[STREAM] 开始调用模型");

        Disposable subscription = chatModel
                .stream(prompt)
                .subscribe(
                        chunk -> {
                            if (chunk.getResult() != null && chunk.getResult().getOutput() != null) {
                                String text = chunk.getResult().getOutput().getText();
                                if (text != null && !text.isEmpty()) {

                                    // ✅ 首Token耗时
                                    if (firstToken.compareAndSet(true, false)) {
                                        long firstTokenCost = System.currentTimeMillis() - streamStart;
                                        System.out.println("[FIRST_TOKEN] 首Token耗时: " + firstTokenCost + " ms");
                                    }
                                    sendChunk(emitter, text);
                                }
                            }
                        },
                        error -> {
                            System.out.println("[ERROR] " + error.getMessage());
                            emitter.completeWithError(error);
                        },
                        () -> {
                            // 发送剩余
                            if (chunkBuffer.length() > 0) {
                                sendChunk(emitter, chunkBuffer.toString());
                            }

                            emitter.complete();
                        }
                );

        emitter.onCompletion(() -> {
            System.out.println("[EMITTER] 完成");
            subscription.dispose();
        });

        emitter.onTimeout(() -> {
            System.out.println("[EMITTER] 超时");
            subscription.dispose();
        });

        emitter.onError(e -> {
            System.out.println("[EMITTER] 错误: " + e.getMessage());
            subscription.dispose();
        });

        return emitter;
    }

    private static void sendChunk(SseEmitter emitter, String text) {
        try {
            emitter.send(SseEmitter.event()
                    .data(text, MediaType.APPLICATION_JSON)
            );
        } catch (IOException e) {
            emitter.completeWithError(e);
        } catch (IllegalStateException ignored) {
            // emitter 已结束
        }
    }
}
