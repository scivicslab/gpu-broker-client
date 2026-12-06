package com.scivicslab.gpubroker.client;

import com.scivicslab.pojoactor.core.ActorSystem;

import java.util.UUID;
import java.util.concurrent.Executor;

/** The executor a stand-in broker's {@code HttpServer} needs: each request is the one message of an actor of its own. */
final class ActorExecutor implements Executor {

    private final ActorSystem system;

    ActorExecutor(ActorSystem system) {
        this.system = system;
    }

    @Override
    public void execute(Runnable command) {
        String name = "request-" + UUID.randomUUID();
        system.actorOf(name, command).tell(Runnable::run).whenComplete((done, failure) -> system.removeActor(name));
    }
}
