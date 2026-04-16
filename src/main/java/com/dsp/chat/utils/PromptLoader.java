package com.dsp.chat.utils;

import jakarta.annotation.PostConstruct;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;

@Component
public class PromptLoader {

    private String cachedPrompt;

    @PostConstruct
    public void init() {
        this.cachedPrompt = loadFromFile();
    }

    public String getSystemPrompt() {
        return cachedPrompt;
    }

    private String loadFromFile() {
        try {
            ClassPathResource resource = new ClassPathResource("prompt/system.txt");

            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8))) {

                return reader.lines().collect(Collectors.joining("\n"));
            }

        } catch (Exception e) {
            throw new RuntimeException("加载提示词失败", e);
        }
    }
}