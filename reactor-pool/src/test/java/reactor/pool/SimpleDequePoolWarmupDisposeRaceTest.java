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

import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;
import reactor.pool.TestUtils.PoolableTest;

import static org.assertj.core.api.Assertions.assertThat;

class SimpleDequePoolWarmupDisposeRaceTest {

	@Test
	void warmupConcurrentWithDisposeMustDestroyResourcesAndReturnPermits() throws Exception {
		AtomicInteger created = new AtomicInteger();
		AtomicInteger destroyed = new AtomicInteger();
		CountDownLatch start = new CountDownLatch(1);

		InstrumentedPool<PoolableTest> pool = PoolBuilder.from(Mono.fromSupplier(() -> new PoolableTest(created.incrementAndGet())))
				.sizeBetween(2, 2)
				.destroyHandler(pt -> Mono.fromRunnable(destroyed::incrementAndGet))
				.buildPool();

		Thread disposer = new Thread(() -> {
			try {
				start.await();
				pool.disposeLater().block();
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}, "disposer");
		disposer.start();

		start.countDown();
		pool.warmup().block();
		disposer.join();

		assertThat(pool.metrics().allocatedSize())
				.as("allocatedSize must be 0 after warmup races with disposeLater")
				.isEqualTo(0);
		assertThat(pool.metrics().idleSize())
				.as("idleSize must be 0 after warmup races with disposeLater")
				.isEqualTo(0);
		assertThat(destroyed.get())
				.as("every created resource must be destroyed when warmup races with disposeLater")
				.isEqualTo(created.get());
	}
}
