package com.scivicslab.gpubroker.client;

import com.scivicslab.pojoactor.core.ActorRef;
import com.scivicslab.pojoactor.core.ActorSystem;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A one-shot signal for a test: {@link #await} returns once {@link #open} has been called.
 *
 * <p>The future is completed by a message to an actor, {@link #open}'s {@code tell}, so the wait is on a future an actor
 * completes; no latch, lock or queue of our own stands behind it.</p>
 */
final class Hold {

    private static final ActorSystem SYSTEM = new ActorSystem("test-holds", 1);

    private final CompletableFuture<Void> opened = new CompletableFuture<>();
    private final ActorRef<CompletableFuture<Void>> gate = SYSTEM.actorOf("hold-" + UUID.randomUUID(), opened);

    /** Lets every waiter through, now and later. */
    void open() {
        gate.tell(f -> f.complete(null));
    }

    /** Waits up to thirty seconds; true when the hold was opened. */
    boolean await() {
        try {
            opened.get(30, TimeUnit.SECONDS);
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }
}
