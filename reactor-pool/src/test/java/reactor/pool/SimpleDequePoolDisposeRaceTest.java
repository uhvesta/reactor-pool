/*
 * Copyright (c) 2026 VMware Inc. or its affiliates, All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package reactor.pool;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import static org.assertj.core.api.Assertions.assertThat;

class SimpleDequePoolDisposeRaceTest {

	@Test
	void concurrentAcquireAndDisposeLaterTerminatesAndLeavesZeroPending() throws InterruptedException {
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .sizeBetween(0, 1)
				           .buildConfig());

		// Hold the single permit so the concurrent acquire enters pendingOffer().
		PooledRef<String> held = pool.acquire().block();
		assertThat(held).isNotNull();

		AtomicBoolean acquireTerminated = new AtomicBoolean();
		AtomicReference<@Nullable Throwable> acquireError = new AtomicReference<>();
		Mono<PooledRef<String>> acquireMono = pool.acquire();
		Mono<Void> disposeMono = pool.disposeLater();

		Thread acquirer = new Thread(() -> acquireMono.subscribe(
				ref -> {
					ref.release().subscribe();
					acquireTerminated.set(true);
				},
				err -> {
					acquireError.set(err);
					acquireTerminated.set(true);
				},
				() -> acquireTerminated.set(true)), "acquirer");

		Thread disposer = new Thread(() -> disposeMono.subscribe(), "disposer");

		acquirer.start();
		disposer.start();
		acquirer.join();
		disposer.join();
		held.release().block();

		assertThat(pool.isDisposed()).isTrue();
		assertThat(acquireTerminated.get()).as("acquire Mono must terminate").isTrue();
		assertThat(acquireError.get()).isInstanceOf(PoolShutdownException.class);
		assertThat(pool.metrics().pendingAcquireSize()).isZero();
	}

	@Test
	void concurrentBackgroundEvictionAndDisposeLaterLeavesNoPendingEvictionTask() throws InterruptedException {
		List<Disposable> scheduledTasks = Collections.synchronizedList(new ArrayList<>());
		Scheduler trackingScheduler = new Scheduler() {
			@Override
			public Disposable schedule(Runnable task) {
				Disposable d = Disposables.single();
				scheduledTasks.add(d);
				return d;
			}

			@Override
			public Disposable schedule(Runnable task, long delay, TimeUnit unit) {
				Disposable d = Disposables.single();
				scheduledTasks.add(d);
				return d;
			}

			@Override
			public Worker createWorker() {
				throw new UnsupportedOperationException();
			}
		};

		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .evictInBackground(Duration.ofSeconds(10), trackingScheduler)
				           .buildConfig());

		Thread evictor = new Thread(pool::evictInBackground, "evictor");
		Thread disposer = new Thread(() -> pool.disposeLater().block(), "disposer");

		evictor.start();
		disposer.start();
		evictor.join();
		disposer.join();

		assertThat(pool.isDisposed()).isTrue();
		synchronized (scheduledTasks) {
			assertThat(scheduledTasks)
					.isNotEmpty()
					.allSatisfy(d -> assertThat(d.isDisposed()).as("scheduled eviction task disposed").isTrue());
		}
	}

	@Test
	void concurrentReleaseOnDisposedPoolDoesNotDecrementAcquiredBelowZero() throws InterruptedException {
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .sizeBetween(0, 1)
				           .buildConfig());

		PooledRef<String> ref = pool.acquire().block();
		assertThat(ref).isNotNull();
		assertThat(pool.metrics().acquiredSize()).isOne();

		pool.disposeLater().block();

		Thread t1 = new Thread(() -> ref.release().block(), "releaser-1");
		Thread t2 = new Thread(() -> ref.release().block(), "releaser-2");

		t1.start();
		t2.start();
		t1.join();
		t2.join();

		assertThat(pool.metrics().acquiredSize()).isZero();
		assertThat(pool.metrics().allocatedSize()).isZero();
	}

	@Test
	void concurrentInvalidateAndReleaseOnDisposedPoolDoesNotDecrementAcquiredBelowZero() throws InterruptedException {
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .sizeBetween(0, 1)
				           .buildConfig());

		PooledRef<String> ref = pool.acquire().block();
		assertThat(ref).isNotNull();
		assertThat(pool.metrics().acquiredSize()).isOne();

		pool.disposeLater().block();

		Thread invalidator = new Thread(() -> ref.invalidate().block(), "invalidator");
		Thread releaser = new Thread(() -> ref.release().block(), "releaser");

		invalidator.start();
		releaser.start();
		invalidator.join();
		releaser.join();

		assertThat(pool.metrics().acquiredSize()).isZero();
		assertThat(pool.metrics().allocatedSize()).isZero();
	}
}
