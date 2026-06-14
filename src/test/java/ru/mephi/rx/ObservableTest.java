package ru.mephi.rx;

import org.junit.jupiter.api.Test;
import ru.mephi.rx.observer.DefaultObserver;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class ObservableTest {

    @Test
    public void testSimpleObservable() {
        DefaultObserver<Integer> observer = new DefaultObserver<>();

        Observable<Integer> observable = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onComplete();
        });

        observable.subscribe(observer);

        assertEquals(List.of(1, 2, 3), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    public void testErrorHandling() {
        DefaultObserver<Integer> observer = new DefaultObserver<>();
        RuntimeException error = new RuntimeException("Test error");

        Observable<Integer> observable = Observable.create(obs -> {
            obs.onNext(1);
            throw error;
        });

        observable.subscribe(observer);

        assertEquals(List.of(1), observer.getItems());
        assertEquals(error, observer.getError());
        assertFalse(observer.isCompleted());
    }

    @Test
    public void testFilter() {
        DefaultObserver<Integer> observer = new DefaultObserver<>();

        Observable<Integer> observable = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onNext(4);
            obs.onNext(5);
            obs.onComplete();
        });

        observable
                .filter(i -> i % 2 == 0)
                .subscribe(observer);

        assertEquals(List.of(2, 4), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    public void testMap() {
        DefaultObserver<String> observer = new DefaultObserver<>();

        Observable<Integer> observable = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onComplete();
        });

        observable
                .map(i -> "Number: " + i)
                .subscribe(observer);

        assertEquals(List.of("Number: 1", "Number: 2", "Number: 3"), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    public void testFlatMap() {
        DefaultObserver<String> observer = new DefaultObserver<>();

        Observable<Integer> source = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onComplete();
        });

        Observable<String> result = source.flatMap(i -> Observable.create(obs -> {
            obs.onNext("Value: " + i);
            obs.onNext("Double: " + (i * 2));
            obs.onComplete();
        }));

        result.subscribe(observer);

        assertEquals(List.of("Value: 1", "Double: 2", "Value: 2", "Double: 4"), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    public void testFlatMapError() {
        DefaultObserver<String> observer = new DefaultObserver<>();
        RuntimeException error = new RuntimeException("Test error");

        Observable<Integer> source = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onComplete();
        });

        Observable<String> result = source.flatMap(i -> {
            if (i == 2) {
                throw error;
            }
            return Observable.create(obs -> {
                obs.onNext("Value: " + i);
                obs.onComplete();
            });
        });

        result.subscribe(observer);

        assertEquals(List.of("Value: 1"), observer.getItems());
        assertEquals(error, observer.getError());
        assertFalse(observer.isCompleted());
    }
} 