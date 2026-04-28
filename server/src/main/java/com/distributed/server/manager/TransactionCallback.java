package com.distributed.server.manager;

@FunctionalInterface
public interface TransactionCallback<T> {
    T execute() throws Exception;
}
