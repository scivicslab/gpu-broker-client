package com.scivicslab.gpubroker.client;

/** A count that is meant to be run as an actor, so that no counter is shared between threads. */
final class Counter {
    private int n;

    int next() {
        return ++n;
    }

    int value() {
        return n;
    }
}
