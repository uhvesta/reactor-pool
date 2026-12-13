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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;
import reactor.pool.TestUtils.PoolableTest;

import static org.assertj.core.api.Assertions.assertThat;

class SimpleDequePoolDrainDisposeRaceTest {

	@Test
	void drainLoopIdleSlotDisposeMustNotDecrementAcquiredBelowZero() throws Exception {
		AtomicInteger created = new AtomicInteger();
		AtomicInteger destroyed = new AtomicInteger();
		CountDownLatch inEvictionCheck = new CountDownLatch(1);
		AtomicInteger checkCount = new AtomicInteger();

		InstrumentedPool<PoolableTest> pool = PoolBuilder.from(Mono.fromSupplier(() -> new PoolableTest(created.incrementAndGet())))
				.sizeBetween(0, 1)
				.destroyHandler(pt -> Mono.fromRunnable(destroyed::incrementAndGet))
				.evictionPredicate((value, meta) -> {
					if (checkCount.incrementAndGet() >= 2) {
						inEvictionCheck.countDown();
					}
					return false;
				})
				.buildPool();

		// Prime pool with one idle resource (first evictionPredicate check runs on release)
		PooledRef<PoolableTest> initial = pool.acquire().block();
		assertThat(initial).isNotNull();
		initial.release().block();
		assertThat(pool.metrics().idleSize()).isEqualTo(1);
		assertThat(pool.metrics().acquiredSize()).isEqualTo(0);

		AtomicReference<PooledRef<PoolableTest>> acquiredRef = new AtomicReference<>();
		AtomicReference<Throwable> acquireError = new AtomicReference<>();
		CountDownLatch acquireDone = new CountDownLatch(1);

		Thread disposer = new Thread(() -> {
			try {
				inEvictionCheck.await();
				pool.disposeLater().block();
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}, "disposer");
		disposer.start();

		pool.acquire().subscribe(
				ref -> {
					acquiredRef.set(ref);
					acquireDone.countDown();
				},
				err -> {
					acquireError.set(err);
					acquireDone.countDown();
				}
		);

		acquireDone.await();
		disposer.join();

		PooledRef<PoolableTest> ref = acquiredRef.get();
		if (ref != null) {
			ref.release().block();
		}

		assertThat(pool.metrics().acquiredSize())
				.as("acquiredSize must never go negative when disposeLater races with idle slot handoff")
				.isEqualTo(0);
		assertThat(pool.metrics().allocatedSize()).isEqualTo(0);
		assertThat(pool.metrics().idleSize()).isEqualTo(0);
		assertThat(destroyed.get()).isEqualTo(created.get());
	}

	@Test
	void drainLoopAllocationDisposeMustReturnPermits() throws Exception {
		AtomicInteger created = new AtomicInteger();
		AtomicInteger destroyed = new AtomicInteger();
		CountDownLatch permitGranted = new CountDownLatch(1);

		AllocationStrategy delegate = new AllocationStrategies.SizeBasedAllocationStrategy(0, 1);
		AllocationStrategy trackingStrategy = new AllocationStrategy() {
			@Override
			public int estimatePermitCount() {
				return delegate.estimatePermitCount();
			}

			@Override
			public int getPermits(int desired) {
				int granted = delegate.getPermits(desired);
				if (granted > 0) {
					permitGranted.countDown();
				}
				return granted;
			}

			@Override
			public int permitGranted() {
				return delegate.permitGranted();
			}

			@Override
			public int permitMinimum() {
				return delegate.permitMinimum();
			}

			@Override
			public int permitMaximum() {
				return delegate.permitMaximum();
			}

			@Override
			public void returnPermits(int returned) {
				delegate.returnPermits(returned);
			}
		};

		InstrumentedPool<PoolableTest> pool = PoolBuilder.from(Mono.fromSupplier(() -> new PoolableTest(created.incrementAndGet())))
				.allocationStrategy(trackingStrategy)
				.destroyHandler(pt -> Mono.fromRunnable(destroyed::incrementAndGet))
				.buildPool();

		AtomicReference<PooledRef<PoolableTest>> acquiredRef = new AtomicReference<>();
		CountDownLatch acquireDone = new CountDownLatch(1);

		Thread disposer = new Thread(() -> {
			try {
				permitGranted.await();
				pool.disposeLater().block();
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}, "disposer");
		disposer.start();

		pool.acquire().subscribe(
				ref -> {
					acquiredRef.set(ref);
					acquireDone.countDown();
				},
				err -> acquireDone.countDown()
		);

		acquireDone.await();
		disposer.join();

		PooledRef<PoolableTest> ref = acquiredRef.get();
		if (ref != null) {
			ref.release().block();
		}

		assertThat(pool.metrics().allocatedSize())
				.as("allocatedSize must return to 0 when disposeLater races with permit allocation in drainLoop")
				.isEqualTo(0);
		assertThat(pool.metrics().acquiredSize()).isEqualTo(0);
		assertThat(destroyed.get()).isEqualTo(created.get());
	}
}
