package ru.mephi.rx.observer;

import java.util.ArrayList;
import java.util.List;

public class DefaultObserver<T> implements Observer<T> {
    private boolean completed;
    private Throwable error;
    private final List<T> items;

    public DefaultObserver() {
        this.items = new ArrayList<>();
    }

    @Override
    public void onNext(T item) {
        if (!completed && error == null) {
            items.add(item);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (!completed) {
            error = t;
        }
    }

    @Override
    public void onComplete() {
        if (error == null) {
            completed = true;
        }
    }

    public boolean isCompleted() {
        return completed;
    }

    public Throwable getError() {
        return error;
    }

    public List<T> getItems() {
        return items;
    }
} 