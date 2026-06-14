package ru.mephi.rx;

import org.junit.jupiter.api.Test;
import ru.mephi.rx.disposable.DefaultDisposable;
import ru.mephi.rx.disposable.Disposable;
import ru.mephi.rx.observer.DefaultObserver;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

public class DisposableTest {

    @Test
    public void testDisposable() {
        AtomicBoolean disposed = new AtomicBoolean(false);
        DefaultDisposable disposable = new DefaultDisposable(disposed);

        assertFalse(disposable.isDisposed());
        assertFalse(disposed.get());

        disposable.dispose();

        assertTrue(disposable.isDisposed());
        assertTrue(disposed.get());

        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

    @Test
    public void testObservableDisposable() {
        DefaultObserver<Integer> observer = new DefaultObserver<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable<Integer> observable = Observable.create(obs -> {
            for (int i = 0; i < 1000; i++) {
                if (i == 5) {
                    completed.set(true);
                }
                obs.onNext(i);
            }
            obs.onComplete();
        });

        Disposable disposable = observable.subscribe(observer);
        assertFalse(disposable.isDisposed());

        while (!completed.get()) {
            Thread.yield();
        }

        disposable.dispose();
        assertTrue(disposable.isDisposed());

        assertEquals(1000, observer.getItems().size());
    }
} 