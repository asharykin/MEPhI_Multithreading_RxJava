package ru.mephi.rx.observer;

import java.util.concurrent.atomic.AtomicBoolean;

public class DisposableObserver<T> implements Observer<T> {
    private final AtomicBoolean disposed;
    private final Observer<T> observer;

    public DisposableObserver(Observer<T> observer, AtomicBoolean disposed) {
        this.observer = observer;
        this.disposed = disposed;
    }

    @Override
    public void onNext(T item) {
        if (!disposed.get()) {
            observer.onNext(item);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (!disposed.get()) {
            observer.onError(t);
        }
    }

    @Override
    public void onComplete() {
        if (!disposed.get()) {
            observer.onComplete();
        }
    }
} 