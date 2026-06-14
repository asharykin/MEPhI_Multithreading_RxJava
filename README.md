# Отчёт по системе реактивного программирования

## 1. Архитектура системы

Система построена на принципах реактивных потоков и включает в себя несколько ключевых уровней абстракции:

*   **Observable (`Observable<T>`)**: Базовый класс, представляющий поток данных. Использует `Consumer<Observer<T>>` для источника данных и предоставляет набор операторов (`map`, `filter`, `flatMap`, `subscribeOn`, `observeOn`).
*   **Observer (`Observer<T>`)**: Интерфейс, определяющий методы обработки элементов потока (`onNext`), ошибок (`onError`) и завершения (`onComplete`).
*   **Schedulers (`Scheduler`)**: Механизм управления потоками, позволяющий переносить выполнение задач между различными контекстами исполнения.
*   **Disposable**: Интерфейс и реализация `DefaultDisposable` позволяют управлять жизненным циклом подписки, предоставляя возможность отмены выполнения.

## 2. Принципы работы планировщиков

Планировщики в данной системе решают задачу управления многопоточностью:

| Планировщик | Тип пула | Область применения |
| :--- | :--- | :--- |
| **`ComputationScheduler`** | `FixedThreadPool` | Интенсивные вычисления, неблокирующие операции. |
| **`IOThreadScheduler`** | `CachedThreadPool` | Ввод-вывод, сетевые запросы, работа с БД. |
| **`SingleThreadScheduler`** | `SingleThreadExecutor` | Операции, требующие строгой последовательности. |

### Различия в механике:
- **`subscribeOn`**: Определяет поток, в котором происходит генерация данных (`source`).
- **`observeOn`**: Переносит вызов методов `Observer` в указанный планировщик, не влияя на то, где данные были созданы.

## 3. Процесс тестирования

Процесс тестирования сфокусирован на корректности обработки данных и работе с многопоточностью:

1.  **Базовая функциональность**: Проверка прохождения элементов через операторы `map` и `filter`.
2.  **Обработка ошибок**: Гарантия передачи исключений в метод `onError` наблюдателя.
3.  **Тестирование Schedulers**:
    *   Использование `CountDownLatch` для синхронизации асинхронных тестов.
    *   Сравнение ID потока для подтверждения переключения контекста.
    *   Проверка комбинированного использования `subscribeOn` и `observeOn`.

## 4. Примеры использования

### 4.1. Базовая цепочка (Map и Filter)
```java
Observable.create(obs -> {
    obs.onNext(1);
    obs.onNext(2);
    obs.onNext(3);
    obs.onComplete();
})
.filter(i -> i % 2 != 0) 
.map(i -> "Number " + i) 
.subscribe(new DefaultObserver<>());
```

### 4.2. Асинхронная обработка (SubscribeOn/ObserveOn)
```java
Observable.create(obs -> {
    obs.onNext(42);
    obs.onComplete();
})
.subscribeOn(IOThreadScheduler.getInstance())
.observeOn(ComputationScheduler.getInstance())
.subscribe(new DefaultObserver<>());
```

### 4.3. Агрегация потоков (FlatMap)
```java
Observable<Integer> source = Observable.create(obs -> {
    obs.onNext(1);
    obs.onComplete();
});

source.flatMap(i -> Observable.create(obs -> {
    obs.onNext("Result from " + i);
    obs.onComplete();
}))
.subscribe(new DefaultObserver<>());
```

## 5. Ключевые выводы

*   **Потокобезопасность**: Реализована через `AtomicBoolean` и `AtomicInteger`.
*   **Гибкость**: Легкое добавление новых операторов.
*   **Корректность**: Логика `flatMap` корректно отслеживает активные подписки.  