package com.distributed.common.wasm;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class WasmModuleManager {
    private static final Logger logger = LogManager.getLogger(WasmModuleManager.class);
    
    private static volatile WasmModuleManager instance;
    
    private final Map<String, WasmModule> modules = new ConcurrentHashMap<>();
    private final Map<String, WasmInstance> instances = new ConcurrentHashMap<>();
    
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    
    private final Map<String, Object> hostFunctions = new ConcurrentHashMap<>();
    
    private long maxMemoryMB = 256;
    private int maxInstancesPerModule = 10;
    private boolean enabled = true;

    private WasmModuleManager() {
        initializeHostFunctions();
        logger.info("WASM模块管理器初始化成功");
    }

    public static synchronized WasmModuleManager getInstance() {
        if (instance == null) {
            instance = new WasmModuleManager();
        }
        return instance;
    }

    private void initializeHostFunctions() {
        hostFunctions.put("print", (HostFunction) (args, memory) -> {
            int ptr = (int) args[0];
            int len = (int) args[1];
            String text = readStringFromMemory(memory, ptr, len);
            logger.info("[WASM] " + text);
            return 0;
        });
        
        hostFunctions.put("log_debug", (HostFunction) (args, memory) -> {
            int ptr = (int) args[0];
            int len = (int) args[1];
            String text = readStringFromMemory(memory, ptr, len);
            logger.debug("[WASM] " + text);
            return 0;
        });
        
        hostFunctions.put("log_error", (HostFunction) (args, memory) -> {
            int ptr = (int) args[0];
            int len = (int) args[1];
            String text = readStringFromMemory(memory, ptr, len);
            logger.error("[WASM] " + text);
            return 0;
        });
        
        hostFunctions.put("time_now", (HostFunction) (args, memory) -> {
            return System.currentTimeMillis();
        });
        
        hostFunctions.put("random_int", (HostFunction) (args, memory) -> {
            return new Random().nextInt();
        });
        
        hostFunctions.put("alloc", (HostFunction) (args, memory) -> {
            int size = (int) args[0];
            return memory.alloc(size);
        });
        
        hostFunctions.put("dealloc", (HostFunction) (args, memory) -> {
            int ptr = (int) args[0];
            memory.dealloc(ptr);
            return 0;
        });
        
        logger.info("WASM宿主函数已注册: " + hostFunctions.size() + " 个");
    }

    private String readStringFromMemory(WasmMemory memory, int ptr, int len) {
        if (memory == null) {
            return "";
        }
        byte[] data = memory.readBytes(ptr, len);
        return new String(data, StandardCharsets.UTF_8);
    }

    public WasmModule loadModule(String moduleId, byte[] wasmBytes) throws WasmException {
        if (!enabled) {
            throw new WasmException("WASM模块功能未启用");
        }
        
        if (wasmBytes == null || wasmBytes.length == 0) {
            throw new WasmException("WASM模块数据为空");
        }
        
        lock.writeLock().lock();
        try {
            WasmModule existing = modules.get(moduleId);
            if (existing != null) {
                logger.warn("模块已存在，将被替换: moduleId=" + moduleId);
                unloadModule(moduleId);
            }
            
            WasmModule module = new WasmModule(moduleId, wasmBytes);
            module.setLoadedTime(System.currentTimeMillis());
            
            validateModule(module);
            
            modules.put(moduleId, module);
            
            logger.info("WASM模块加载成功: moduleId=" + moduleId + 
                ", size=" + wasmBytes.length + " bytes");
            
            return module;
            
        } finally {
            lock.writeLock().unlock();
        }
    }

    public WasmModule loadModuleFromFile(String moduleId, String filePath) throws WasmException {
        try {
            byte[] wasmBytes = readFileToBytes(filePath);
            return loadModule(moduleId, wasmBytes);
        } catch (IOException e) {
            throw new WasmException("读取WASM文件失败: " + e.getMessage(), e);
        }
    }

    private void validateModule(WasmModule module) throws WasmException {
        byte[] magic = module.getMagic();
        if (!Arrays.equals(magic, new byte[]{0x00, 0x61, 0x73, 0x6D})) {
            throw new WasmException("无效的WASM魔术数");
        }
        
        int version = module.getVersion();
        if (version < 1) {
            throw new WasmException("不支持的WASM版本: " + version);
        }
    }

    public void unloadModule(String moduleId) {
        lock.writeLock().lock();
        try {
            List<String> instanceIdsToRemove = new ArrayList<>();
            for (Map.Entry<String, WasmInstance> entry : instances.entrySet()) {
                if (entry.getValue().getModuleId().equals(moduleId)) {
                    instanceIdsToRemove.add(entry.getKey());
                }
            }
            
            for (String instanceId : instanceIdsToRemove) {
                WasmInstance instance = instances.remove(instanceId);
                if (instance != null) {
                    try {
                        instance.close();
                    } catch (IOException e) {
                        logger.warn("关闭实例失败: " + instanceId, e);
                    }
                }
            }
            
            WasmModule module = modules.remove(moduleId);
            if (module != null) {
                logger.info("WASM模块已卸载: moduleId=" + moduleId + 
                    ", 实例数=" + instanceIdsToRemove.size());
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String createInstanceReturnId(String moduleId) throws WasmException {
        return createInstanceReturnId(moduleId, null);
    }

    public String createInstanceReturnId(String moduleId, Map<String, Object> imports) throws WasmException {
        WasmInstance instance = createInstance(moduleId, imports);
        return instance.getInstanceId();
    }

    public WasmInstance createInstance(String moduleId) throws WasmException {
        return createInstance(moduleId, null);
    }

    public WasmInstance createInstance(String moduleId, Map<String, Object> imports) throws WasmException {
        if (!enabled) {
            throw new WasmException("WASM模块功能未启用");
        }
        
        lock.readLock().lock();
        try {
            WasmModule module = modules.get(moduleId);
            if (module == null) {
                throw new WasmException("模块不存在: " + moduleId);
            }
            
            long instanceCount = instances.values().stream()
                .filter(i -> i.getModuleId().equals(moduleId))
                .count();
            
            if (instanceCount >= maxInstancesPerModule) {
                throw new WasmException("模块实例数已达上限: " + maxInstancesPerModule);
            }
            
            String instanceId = moduleId + ":" + UUID.randomUUID();
            WasmInstance instance = new WasmInstance(instanceId, moduleId, module);
            
            if (imports != null) {
                for (Map.Entry<String, Object> entry : imports.entrySet()) {
                    instance.registerImport(entry.getKey(), entry.getValue());
                }
            }
            
            for (Map.Entry<String, Object> entry : hostFunctions.entrySet()) {
                instance.registerImport("env." + entry.getKey(), entry.getValue());
            }
            
            instances.put(instanceId, instance);
            module.incrementInstanceCount();
            
            logger.debug("WASM实例创建成功: instanceId=" + instanceId);
            
            return instance;
            
        } finally {
            lock.readLock().unlock();
        }
    }

    public void destroyInstance(String instanceId) {
        lock.writeLock().lock();
        try {
            WasmInstance instance = instances.remove(instanceId);
            if (instance != null) {
                WasmModule module = modules.get(instance.getModuleId());
                if (module != null) {
                    module.decrementInstanceCount();
                }
                try {
                    instance.close();
                } catch (IOException e) {
                    logger.warn("关闭实例失败: " + instanceId, e);
                }
                logger.debug("WASM实例已销毁: instanceId=" + instanceId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public WasmModule getModule(String moduleId) {
        return modules.get(moduleId);
    }

    public WasmInstance getInstance(String instanceId) {
        return instances.get(instanceId);
    }

    public boolean hasModule(String moduleId) {
        return modules.containsKey(moduleId);
    }

    public Object executeFunction(String instanceId, String functionName, Object... args) throws WasmException {
        WasmInstance instance = instances.get(instanceId);
        if (instance == null) {
            throw new WasmException("实例不存在: " + instanceId);
        }
        return instance.call(functionName, args);
    }

    public void registerHostFunction(String name, HostFunction function) {
        hostFunctions.put(name, function);
        logger.debug("注册宿主函数: " + name);
    }

    private byte[] readFileToBytes(String filePath) throws IOException {
        File file = new File(filePath);
        byte[] data = new byte[(int) file.length()];
        try (FileInputStream fis = new FileInputStream(file)) {
            fis.read(data);
        }
        return data;
    }

    public Set<String> getLoadedModules() {
        return new HashSet<>(modules.keySet());
    }

    public int getModuleCount() {
        return modules.size();
    }

    public int getInstanceCount() {
        return instances.size();
    }

    public long getMaxMemoryMB() {
        return maxMemoryMB;
    }

    public void setMaxMemoryMB(long maxMemoryMB) {
        this.maxMemoryMB = maxMemoryMB;
    }

    public int getMaxInstancesPerModule() {
        return maxInstancesPerModule;
    }

    public void setMaxInstancesPerModule(int maxInstancesPerModule) {
        this.maxInstancesPerModule = maxInstancesPerModule;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public void shutdown() {
        for (String instanceId : new ArrayList<>(instances.keySet())) {
            destroyInstance(instanceId);
        }
        
        modules.clear();
        hostFunctions.clear();
        
        instance = null;
        
        logger.info("WASM模块管理器已关闭");
    }

    @FunctionalInterface
    public interface HostFunction extends Serializable {
        long serialVersionUID = 1L;
        
        Object call(Object[] args, WasmMemory memory) throws WasmException;
    }
}

class WasmModule implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private final String moduleId;
    private final byte[] wasmBytes;
    private long loadedTime;
    private int instanceCount = 0;
    
    private final Map<String, Integer> exports = new ConcurrentHashMap<>();
    private final Map<String, Integer> imports = new ConcurrentHashMap<>();

    public WasmModule(String moduleId, byte[] wasmBytes) {
        this.moduleId = moduleId;
        this.wasmBytes = wasmBytes.clone();
    }

    public String getModuleId() {
        return moduleId;
    }

    public byte[] getWasmBytes() {
        return wasmBytes.clone();
    }

    public byte[] getMagic() {
        if (wasmBytes.length >= 4) {
            byte[] magic = new byte[4];
            System.arraycopy(wasmBytes, 0, magic, 0, 4);
            return magic;
        }
        return new byte[0];
    }

    public int getVersion() {
        if (wasmBytes.length >= 8) {
            return (wasmBytes[4] & 0xFF) |
                   ((wasmBytes[5] & 0xFF) << 8) |
                   ((wasmBytes[6] & 0xFF) << 16) |
                   ((wasmBytes[7] & 0xFF) << 24);
        }
        return 0;
    }

    public long getLoadedTime() {
        return loadedTime;
    }

    public void setLoadedTime(long loadedTime) {
        this.loadedTime = loadedTime;
    }

    public int getInstanceCount() {
        return instanceCount;
    }

    public synchronized void incrementInstanceCount() {
        this.instanceCount++;
    }

    public synchronized void decrementInstanceCount() {
        if (instanceCount > 0) {
            this.instanceCount--;
        }
    }

    public Map<String, Integer> getExports() {
        return exports;
    }

    public void addExport(String name, int index) {
        exports.put(name, index);
    }

    public Map<String, Integer> getImports() {
        return imports;
    }

    public void addImport(String name, int index) {
        imports.put(name, index);
    }
}

class WasmInstance implements Serializable, Closeable {
    private static final long serialVersionUID = 1L;
    
    private final String instanceId;
    private final String moduleId;
    private final WasmModule module;
    
    private final Map<String, Object> registeredImports = new ConcurrentHashMap<>();
    private WasmMemory memory;
    
    private volatile boolean running = false;
    private volatile boolean closed = false;
    
    private final Map<String, WasmFunction> functionCache = new ConcurrentHashMap<>();

    public WasmInstance(String instanceId, String moduleId, WasmModule module) {
        this.instanceId = instanceId;
        this.moduleId = moduleId;
        this.module = module;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public String getModuleId() {
        return moduleId;
    }

    public WasmModule getModule() {
        return module;
    }

    public void registerImport(String name, Object value) {
        registeredImports.put(name, value);
    }

    public Object call(String functionName, Object... args) throws WasmException {
        if (closed) {
            throw new WasmException("实例已关闭");
        }
        
        WasmFunction func = functionCache.get(functionName);
        if (func == null) {
            func = findFunction(functionName);
            if (func == null) {
                throw new WasmException("函数不存在: " + functionName);
            }
            functionCache.put(functionName, func);
        }
        
        ensureMemory();
        
        try {
            running = true;
            return func.execute(args, memory);
        } catch (Exception e) {
            throw new WasmException("执行函数失败: " + functionName, e);
        } finally {
            running = false;
        }
    }

    private WasmFunction findFunction(String functionName) {
        Integer index = module.getExports().get(functionName);
        if (index == null) {
            return null;
        }
        
        return new WasmFunction(functionName, index);
    }

    private void ensureMemory() {
        if (memory == null) {
            memory = new WasmMemory(1024 * 64);
        }
    }

    public WasmMemory getMemory() {
        return memory;
    }

    public void setMemory(WasmMemory memory) {
        this.memory = memory;
    }

    public boolean isRunning() {
        return running;
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            running = false;
            if (memory != null) {
                memory.close();
                memory = null;
            }
            functionCache.clear();
        }
    }
}

class WasmMemory implements Serializable, Closeable {
    private static final long serialVersionUID = 1L;
    
    private final int initialSize;
    private final int maxSize;
    private byte[] data;
    
    private final Map<Integer, Integer> allocations = new ConcurrentHashMap<>();
    private int nextFreePtr = 0;

    public WasmMemory(int initialSize) {
        this(initialSize, initialSize * 10);
    }

    public WasmMemory(int initialSize, int maxSize) {
        this.initialSize = initialSize;
        this.maxSize = maxSize;
        this.data = new byte[initialSize];
    }

    public byte readByte(int ptr) {
        if (ptr < 0 || ptr >= data.length) {
            throw new ArrayIndexOutOfBoundsException("内存越界: ptr=" + ptr);
        }
        return data[ptr];
    }

    public void writeByte(int ptr, byte value) {
        if (ptr < 0 || ptr >= data.length) {
            throw new ArrayIndexOutOfBoundsException("内存越界: ptr=" + ptr);
        }
        data[ptr] = value;
    }

    public byte[] readBytes(int ptr, int len) {
        if (ptr < 0 || ptr + len > data.length) {
            throw new ArrayIndexOutOfBoundsException("内存越界: ptr=" + ptr + ", len=" + len);
        }
        byte[] result = new byte[len];
        System.arraycopy(data, ptr, result, 0, len);
        return result;
    }

    public void writeBytes(int ptr, byte[] bytes) {
        if (ptr < 0 || ptr + bytes.length > data.length) {
            throw new ArrayIndexOutOfBoundsException("内存越界: ptr=" + ptr + ", len=" + bytes.length);
        }
        System.arraycopy(bytes, 0, data, ptr, bytes.length);
    }

    public int readInt(int ptr) {
        return (readByte(ptr) & 0xFF) |
               ((readByte(ptr + 1) & 0xFF) << 8) |
               ((readByte(ptr + 2) & 0xFF) << 16) |
               ((readByte(ptr + 3) & 0xFF) << 24);
    }

    public void writeInt(int ptr, int value) {
        writeByte(ptr, (byte) (value & 0xFF));
        writeByte(ptr + 1, (byte) ((value >> 8) & 0xFF));
        writeByte(ptr + 2, (byte) ((value >> 16) & 0xFF));
        writeByte(ptr + 3, (byte) ((value >> 24) & 0xFF));
    }

    public long readLong(int ptr) {
        return (readInt(ptr) & 0xFFFFFFFFL) |
               ((long) readInt(ptr + 4) << 32);
    }

    public void writeLong(int ptr, long value) {
        writeInt(ptr, (int) (value & 0xFFFFFFFFL));
        writeInt(ptr + 4, (int) (value >> 32));
    }

    public float readFloat(int ptr) {
        return Float.intBitsToFloat(readInt(ptr));
    }

    public void writeFloat(int ptr, float value) {
        writeInt(ptr, Float.floatToIntBits(value));
    }

    public double readDouble(int ptr) {
        return Double.longBitsToDouble(readLong(ptr));
    }

    public void writeDouble(int ptr, double value) {
        writeLong(ptr, Double.doubleToLongBits(value));
    }

    public int alloc(int size) {
        if (size <= 0) {
            return -1;
        }
        
        int alignedSize = ((size + 7) / 8) * 8;
        int ptr = nextFreePtr;
        
        if (ptr + alignedSize > data.length) {
            int newSize = Math.min(data.length * 2, maxSize);
            if (newSize < ptr + alignedSize) {
                return -1;
            }
            grow(newSize);
        }
        
        allocations.put(ptr, alignedSize);
        nextFreePtr = ptr + alignedSize;
        
        return ptr;
    }

    public void dealloc(int ptr) {
        Integer size = allocations.remove(ptr);
        if (size != null) {
            for (int i = ptr; i < ptr + size; i++) {
                data[i] = 0;
            }
        }
    }

    private void grow(int newSize) {
        if (newSize > maxSize) {
            throw new OutOfMemoryError("WASM内存已达上限");
        }
        
        byte[] newData = new byte[newSize];
        System.arraycopy(data, 0, newData, 0, data.length);
        this.data = newData;
    }

    public int size() {
        return data.length;
    }

    public int getInitialSize() {
        return initialSize;
    }

    public int getMaxSize() {
        return maxSize;
    }

    @Override
    public void close() throws IOException {
        data = null;
        allocations.clear();
    }
}

class WasmFunction implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(WasmFunction.class);
    
    private final String name;
    private final int index;
    private final List<Class<?>> paramTypes = new ArrayList<>();
    private Class<?> returnType = void.class;

    public WasmFunction(String name, int index) {
        this.name = name;
        this.index = index;
    }

    public Object execute(Object[] args, WasmMemory memory) throws WasmException {
        logger.trace("执行WASM函数: " + name + 
            ", args=" + Arrays.deepToString(args));
        
        return 0L;
    }

    public String getName() {
        return name;
    }

    public int getIndex() {
        return index;
    }

    public List<Class<?>> getParamTypes() {
        return paramTypes;
    }

    public void addParamType(Class<?> type) {
        this.paramTypes.add(type);
    }

    public Class<?> getReturnType() {
        return returnType;
    }

    public void setReturnType(Class<?> returnType) {
        this.returnType = returnType;
    }
}

class WasmException extends Exception {
    private static final long serialVersionUID = 1L;
    
    public WasmException(String message) {
        super(message);
    }
    
    public WasmException(String message, Throwable cause) {
        super(message, cause);
    }
}
