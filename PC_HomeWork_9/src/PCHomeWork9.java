import java.util.ArrayList;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

final class Promise<T> {
    private final Future<T> future;
    private final List<Consumer<Result<T>>> callbacks = new ArrayList<>();
    private Result<T> result;

    public Promise(ExecutorService executor) {
        future = new Future<>(this, executor);
    }

    public Future<T> toFuture() {
        return future;
    }

    public boolean complete(T value) {
        return finish(new Result.Success<>(value));
    }

    public boolean fail(Throwable error) {
        return finish(new Result.Failure<>(error));
    }

    private boolean finish(Result<T> outcome) {
        synchronized (this) {
            if (result != null) {
                return false;
            }
            result = outcome;
            notifyAll();
        }

        for (Consumer<Result<T>> callback : callbacks) {
            callback.accept(outcome);
        }
        callbacks.clear();
        return true;
    }

    void onComplete(Consumer<Result<T>> callback) {
        synchronized (this) {
            if (result == null) {
                callbacks.add(callback);
                return;
            }
        }
        callback.accept(result);
    }

    synchronized Optional<Result<T>> get() {
        return Optional.ofNullable(result);
    }

    synchronized T await() throws InterruptedException, ExecutionException {
        while (result == null) {
            wait();
        }
        if (result instanceof Result.Failure<T> failure) {
            throw new ExecutionException(failure.error());
        }
        return ((Result.Success<T>) result).value();
    }
}

final class Future<T> {
    private final Promise<T> promise;
    private final ExecutorService executor;

    Future(Promise<T> promise, ExecutorService executor) {
        this.promise = promise;
        this.executor = Objects.requireNonNull(executor);
    }

    public static <T> Future<T> async(Callable<T> task, ExecutorService executor) {
        Promise<T> promise = new Promise<>(executor);
        run(executor, promise, () -> promise.complete(task.call()));
        return promise.toFuture();
    }

    private interface Task {
        void run() throws Exception;
    }

    private static void run(ExecutorService executor, Promise<?> target, Task task) {
        try {
            executor.execute(() -> {
                try {
                    task.run();
                } catch (Throwable error) {
                    target.fail(error);
                }
            });
        } catch (RejectedExecutionException error) {
            target.fail(error);
        }
    }

    public Optional<Result<T>> get() {
        return promise.get();
    }

    public boolean isDone() {
        return get().isPresent();
    }

    public T await() throws InterruptedException, ExecutionException {
        return promise.await();
    }

    private void onSuccess(Consumer<T> action, Promise<?> target) {
        promise.onComplete(result -> {
            if (result instanceof Result.Failure<T> failure) {
                target.fail(failure.error());
            } else {
                action.accept(((Result.Success<T>) result).value());
            }
        });
    }

    public <U> Future<U> map(Function<T, U> f) {
        Promise<U> next = new Promise<>(executor);
        onSuccess(value -> run(executor, next, () -> next.complete(f.apply(value))), next);
        return next.toFuture();
    }

    public <U> Future<U> flatMap(Function<T, Future<U>> f) {
        Promise<U> next = new Promise<>(executor);
        onSuccess(value -> run(executor, next, () -> {
            Future<U> inner = f.apply(value);
            inner.onSuccess(next::complete, next);
        }), next);
        return next.toFuture();
    }
}

sealed interface Result<T> {
    record Success<T>(T value) implements Result<T> {}

    record Failure<T>(Throwable error) implements Result<T> {
        public Failure {
            Objects.requireNonNull(error);
        }
    }
}

class Main {
    public static void main(String[] args) throws Exception {
        try (var executor = Executors.newSingleThreadExecutor()) {
            Promise<Integer> promise = new Promise<>(executor);
            Future<Integer> future = promise.toFuture();

            Future<Integer> doubled = future.map(x -> x * 2);

            System.out.println(future.isDone());
            promise.complete(5);
            System.out.println(future.await());
            System.out.println(doubled.await());
        }
    }
}
