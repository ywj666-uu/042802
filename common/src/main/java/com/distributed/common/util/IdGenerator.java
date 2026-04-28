package com.distributed.common.util;

import java.util.UUID;

public class IdGenerator {
    
    public static String generateId() {
        return UUID.randomUUID().toString().replace("-", "");
    }
    
    public static String generateShortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
    }
    
    public static String generateShareCode() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase();
    }
}
