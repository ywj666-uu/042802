package com.distributed.common.util;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;

public class TextSummarizer {
    
    private static final Set<String> STOP_WORDS = new HashSet<>(Arrays.asList(
        "的", "了", "是", "在", "有", "和", "与", "或", "这", "那", "之", "为",
        "以", "于", "上", "下", "中", "时", "就", "也", "都", "而", "及", "与",
        "the", "a", "an", "is", "are", "was", "were", "be", "been", "being",
        "of", "in", "to", "for", "on", "with", "at", "by", "from", "as",
        "and", "or", "but", "so", "if", "then", "this", "that", "these", "those",
        "i", "me", "my", "we", "our", "you", "your", "he", "his", "she", "her",
        "it", "its", "they", "their", "what", "which", "who", "whom", "when",
        "where", "why", "how", "all", "each", "every", "both", "few", "more",
        "most", "other", "some", "such", "no", "nor", "not", "only", "own",
        "same", "so", "than", "too", "very", "can", "will", "just", "should",
        "could", "would", "may", "might", "must", "shall", "can't", "won't"
    ));

    private static final int MAX_KEYWORDS = 20;
    private static final int SUMMARY_SENTENCES = 5;

    public static String extractText(File file) throws IOException {
        String fileName = file.getName().toLowerCase();
        
        if (fileName.endsWith(".txt")) {
            return readTextFile(file);
        } else if (fileName.endsWith(".csv")) {
            return readCSVFile(file);
        } else if (fileName.endsWith(".json")) {
            return readJSONFile(file);
        } else if (fileName.endsWith(".xml")) {
            return readXMLFile(file);
        } else if (fileName.endsWith(".md")) {
            return readMarkdownFile(file);
        } else {
            return readBinaryFileAsText(file);
        }
    }

    private static String readTextFile(File file) throws IOException {
        Path path = file.toPath();
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        return String.join("\n", lines);
    }

    private static String readCSVFile(File file) throws IOException {
        StringBuilder content = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                content.append(line.replace(",", " ")).append(" ");
            }
        }
        return content.toString();
    }

    private static String readJSONFile(File file) throws IOException {
        String content = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
        return content.replaceAll("[{}\":,\\[\\]]", " ");
    }

    private static String readXMLFile(File file) throws IOException {
        String content = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
        return content.replaceAll("<[^>]+>", " ");
    }

    private static String readMarkdownFile(File file) throws IOException {
        String content = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
        return content.replaceAll("[#*\\[\\]()]", " ");
    }

    private static String readBinaryFileAsText(File file) throws IOException {
        StringBuilder content = new StringBuilder();
        try (FileInputStream fis = new FileInputStream(file)) {
            byte[] buffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = fis.read(buffer)) != -1) {
                for (int i = 0; i < bytesRead; i++) {
                    byte b = buffer[i];
                    if (b >= 32 && b < 127) {
                        content.append((char) b);
                    } else {
                        content.append(' ');
                    }
                }
            }
        }
        return content.toString();
    }

    public static List<String> extractKeywords(String text) {
        if (text == null || text.trim().isEmpty()) {
            return new ArrayList<>();
        }

        String[] words = text.toLowerCase().split("[^a-zA-Z0-9\\u4e00-\\u9fa5]+");
        
        Map<String, Integer> wordCount = new HashMap<>();
        for (String word : words) {
            if (word.length() < 2) continue;
            if (STOP_WORDS.contains(word)) continue;
            
            wordCount.put(word, wordCount.getOrDefault(word, 0) + 1);
        }

        return wordCount.entrySet().stream()
            .sorted((e1, e2) -> e2.getValue().compareTo(e1.getValue()))
            .limit(MAX_KEYWORDS)
            .map(Map.Entry::getKey)
            .collect(Collectors.toList());
    }

    public static Map<String, Double> calculateTFIDF(String text) {
        if (text == null || text.trim().isEmpty()) {
            return new HashMap<>();
        }

        String[] words = text.toLowerCase().split("[^a-zA-Z0-9\\u4e00-\\u9fa5]+");
        
        int totalWords = 0;
        Map<String, Integer> termFrequency = new HashMap<>();
        
        for (String word : words) {
            if (word.length() < 2) continue;
            if (STOP_WORDS.contains(word)) continue;
            
            termFrequency.put(word, termFrequency.getOrDefault(word, 0) + 1);
            totalWords++;
        }

        Map<String, Double> tfidf = new HashMap<>();
        for (Map.Entry<String, Integer> entry : termFrequency.entrySet()) {
            String word = entry.getKey();
            int count = entry.getValue();
            
            double tf = (double) count / totalWords;
            double idf = Math.log(1 + 1.0 / (1 + (count > 0 ? 1 : 0)));
            double score = tf * idf * 1000;
            
            tfidf.put(word, score);
        }

        return tfidf;
    }

    public static String generateSummary(String text) {
        if (text == null || text.trim().isEmpty()) {
            return "";
        }

        List<String> sentences = splitSentences(text);
        
        if (sentences.isEmpty()) {
            return text.length() > 200 ? text.substring(0, 200) + "..." : text;
        }

        Map<String, Double> wordScores = calculateTFIDF(text);
        
        Map<Integer, Double> sentenceScores = new HashMap<>();
        
        for (int i = 0; i < sentences.size(); i++) {
            String sentence = sentences.get(i);
            double score = scoreSentence(sentence, wordScores);
            
            double positionBonus = 1.0;
            if (i == 0) positionBonus = 1.5;
            else if (i == sentences.size() - 1) positionBonus = 1.2;
            
            double lengthBonus = Math.min(1.0, sentence.length() / 50.0);
            
            sentenceScores.put(i, score * positionBonus * lengthBonus);
        }

        List<Integer> topSentenceIndices = sentenceScores.entrySet().stream()
            .sorted((e1, e2) -> e2.getValue().compareTo(e1.getValue()))
            .limit(Math.min(SUMMARY_SENTENCES, sentences.size()))
            .map(Map.Entry::getKey)
            .sorted()
            .collect(Collectors.toList());

        StringBuilder summary = new StringBuilder();
        for (int index : topSentenceIndices) {
            if (summary.length() > 0) {
                summary.append(" ");
            }
            summary.append(sentences.get(index).trim());
        }

        return summary.toString();
    }

    private static List<String> splitSentences(String text) {
        List<String> sentences = new ArrayList<>();
        
        String[] parts = text.split("[。！？.!?]+");
        
        for (String part : parts) {
            String trimmed = part.trim();
            if (trimmed.length() > 5) {
                sentences.add(trimmed);
            }
        }
        
        return sentences;
    }

    private static double scoreSentence(String sentence, Map<String, Double> wordScores) {
        String[] words = sentence.toLowerCase().split("[^a-zA-Z0-9\\u4e00-\\u9fa5]+");
        double totalScore = 0;
        int validWordCount = 0;
        
        for (String word : words) {
            if (word.length() < 2) continue;
            if (STOP_WORDS.contains(word)) continue;
            
            Double score = wordScores.get(word);
            if (score != null) {
                totalScore += score;
                validWordCount++;
            }
        }
        
        return validWordCount > 0 ? totalScore / validWordCount : 0;
    }

    public static double calculateSimilarity(String text1, String text2) {
        List<String> keywords1 = extractKeywords(text1);
        List<String> keywords2 = extractKeywords(text2);
        
        Set<String> allKeywords = new HashSet<>();
        allKeywords.addAll(keywords1);
        allKeywords.addAll(keywords2);
        
        if (allKeywords.isEmpty()) {
            return 0.0;
        }
        
        int commonCount = 0;
        for (String kw : keywords1) {
            if (keywords2.contains(kw)) {
                commonCount++;
            }
        }
        
        return (double) commonCount / allKeywords.size();
    }

    public static double calculateSimilarityWithWeights(Map<String, Double> scores1, Map<String, Double> scores2) {
        if (scores1.isEmpty() || scores2.isEmpty()) {
            return 0.0;
        }
        
        Set<String> allWords = new HashSet<>();
        allWords.addAll(scores1.keySet());
        allWords.addAll(scores2.keySet());
        
        double dotProduct = 0;
        double magnitude1 = 0;
        double magnitude2 = 0;
        
        for (String word : allWords) {
            double s1 = scores1.getOrDefault(word, 0.0);
            double s2 = scores2.getOrDefault(word, 0.0);
            
            dotProduct += s1 * s2;
            magnitude1 += s1 * s1;
            magnitude2 += s2 * s2;
        }
        
        if (magnitude1 == 0 || magnitude2 == 0) {
            return 0.0;
        }
        
        return dotProduct / (Math.sqrt(magnitude1) * Math.sqrt(magnitude2));
    }
}
