package ru.mephi.rx.scheduler;

public interface Scheduler {

    void execute(Runnable task);

    void shutdown();
} 