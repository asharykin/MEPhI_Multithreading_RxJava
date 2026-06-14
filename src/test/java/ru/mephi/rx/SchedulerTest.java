package ru.mephi.rx;

import org.junit.jupiter.api.Test;
import ru.mephi.rx.observer.DefaultObserver;
import ru.mephi.rx.observer.Observer;
import ru.mephi.rx.scheduler.ComputationScheduler;
import ru.mephi.rx.scheduler.IOThreadScheduler;
import ru.mephi.rx.scheduler.SingleThreadScheduler;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class SchedulerTest {

    @Test
    public void testSubscribeOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger threadId = new AtomicInteger();
        DefaultObserver<Integer> observer = new DefaultObserver<>();

        Observable<Integer> observable = Observable.create(obs -> {
            threadId.set((int) Thread.currentThread().getId());
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onComplete();
            latch.countDown();
        });

        observable
                .subscribeOn(IOThreadScheduler.getInstance())
                .subscribe(observer);

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertNotEquals(Thread.currentThread().getId(), threadId.get());
        assertEquals(List.of(1, 2, 3), observer.getItems());
        assertTrue(observer.isCompleted());
    }

    @Test
    public void testObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        AtomicInteger observeThreadId = new AtomicInteger();

        Observer<Integer> observer = new Observer<>() {

            @Override
            public void onNext(Integer item) {
                observeThreadId.set((int) Thread.currentThread().getId());
                latch.countDown();
            }
            @Override
            public void onComplete() {
            }
            @Override
            public void onError(Throwable e) {
            }
        };

        Observable<Integer> observable = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onComplete();
        });

        observable
                .observeOn(ComputationScheduler.getInstance())
                .subscribe(observer);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotEquals(Thread.currentThread().getId(), observeThreadId.get());
    }

    @Test
    public void testSubscribeOnAndObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        AtomicInteger subscribeThreadId = new AtomicInteger();
        AtomicInteger observeThreadId = new AtomicInteger();

        Observable<Integer> observable = Observable.create(obs -> {
            subscribeThreadId.set((int) Thread.currentThread().getId());
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onComplete();
        });

        observable
                .subscribeOn(IOThreadScheduler.getInstance())
                .observeOn(ComputationScheduler.getInstance())
                .subscribe(new DefaultObserver<>() {

                    @Override
                    public void onNext(Integer item) {
                        observeThreadId.set((int) Thread.currentThread().getId());
                        super.onNext(item);
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotEquals(Thread.currentThread().getId(), subscribeThreadId.get());
        assertNotEquals(Thread.currentThread().getId(), observeThreadId.get());
        assertNotEquals(subscribeThreadId.get(), observeThreadId.get());
    }

    @Test
    public void testSingleThreadScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        DefaultObserver<Integer> observer = new DefaultObserver<>();

        Observable<Integer> observable = Observable.create(obs -> {
            obs.onNext(1);
            obs.onNext(2);
            obs.onNext(3);
            obs.onComplete();
            latch.countDown();
        });

        observable
                .subscribeOn(SingleThreadScheduler.getInstance())
                .subscribe(observer);

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3), observer.getItems());
        assertTrue(observer.isCompleted());
    }
} 