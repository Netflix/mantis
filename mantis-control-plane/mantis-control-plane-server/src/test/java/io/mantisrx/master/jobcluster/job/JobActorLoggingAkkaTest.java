/*
 * Copyright 2026 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.mantisrx.master.jobcluster.job;

import static io.mantisrx.master.jobcluster.proto.BaseResponse.ResponseCode.SUCCESS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.testkit.javadsl.TestKit;
import com.netflix.mantis.master.scheduler.TestHelpers;
import io.mantisrx.common.Ack;
import io.mantisrx.master.events.AuditEventSubscriberLoggingImpl;
import io.mantisrx.master.events.LifecycleEventPublisher;
import io.mantisrx.master.events.LifecycleEventPublisherImpl;
import io.mantisrx.master.events.StatusEventSubscriberLoggingImpl;
import io.mantisrx.master.events.WorkerEventSubscriberLoggingImpl;
import io.mantisrx.master.jobcluster.proto.JobProto;
import io.mantisrx.runtime.MachineDefinition;
import io.mantisrx.runtime.descriptor.SchedulingInfo;
import io.mantisrx.runtime.descriptor.StageScalingPolicy;
import io.mantisrx.runtime.descriptor.StageScalingPolicy.ScalingReason;
import io.mantisrx.runtime.descriptor.StageScalingPolicy.Strategy;
import io.mantisrx.server.master.domain.IJobClusterDefinition;
import io.mantisrx.server.master.domain.JobDefinition;
import io.mantisrx.server.master.domain.JobId;
import io.mantisrx.server.master.persistence.MantisJobStore;
import io.mantisrx.server.master.scheduler.MantisScheduler;
import io.mantisrx.shaded.com.google.common.collect.Lists;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

public class JobActorLoggingAkkaTest {

    private static ActorSystem system;
    private static final LifecycleEventPublisher lifecycleEventPublisher = new LifecycleEventPublisherImpl(
            new AuditEventSubscriberLoggingImpl(),
            new StatusEventSubscriberLoggingImpl(),
            new WorkerEventSubscriberLoggingImpl());

    @BeforeClass
    public static void setup() {
        system = ActorSystem.create();
        Properties props = new Properties();
        props.setProperty("mantis.scheduling.reservation.enabled", "true");
        TestHelpers.setupMasterConfig(props);
    }

    @AfterClass
    public static void tearDown() {
        TestKit.shutdownActorSystem(system);
        system = null;
    }

    @Test
    public void jobActorEmitsJobIdOnEveryLogLine() throws Exception {
        final TestKit probe = new TestKit(system);
        String clusterName = "jobActorLoggingTest";
        JobId jobId = new JobId(clusterName, 1);

        Logger log4jLogger = Logger.getLogger(JobActor.class);
        Level previousLevel = log4jLogger.getLevel();
        log4jLogger.setLevel(Level.INFO);
        List<String> messages = new CopyOnWriteArrayList<>();
        AppenderSkeleton appender = new AppenderSkeleton() {
            @Override
            protected void append(LoggingEvent event) {
                messages.add(event.getRenderedMessage());
            }

            @Override
            public void close() {}

            @Override
            public boolean requiresLayout() {
                return false;
            }
        };
        log4jLogger.addAppender(appender);

        try {
            MantisScheduler schedulerMock = mock(MantisScheduler.class);
            when(schedulerMock.schedulerHandlesAllocationRetries()).thenReturn(true);
            when(schedulerMock.upsertReservation(any())).thenReturn(CompletableFuture.completedFuture(Ack.getInstance()));
            when(schedulerMock.cancelReservation(any())).thenReturn(CompletableFuture.completedFuture(Ack.getInstance()));
            MantisJobStore jobStoreMock = mock(MantisJobStore.class);

            Map<ScalingReason, Strategy> smap = new HashMap<>();
            smap.put(ScalingReason.CPU, new Strategy(ScalingReason.CPU, 0.5, 0.75, null));
            SchedulingInfo sInfo = new SchedulingInfo.Builder()
                    .numberOfStages(1)
                    .multiWorkerScalableStageWithConstraints(1,
                            new MachineDefinition(1.0, 1.0, 1.0, 3),
                            Lists.newArrayList(),
                            Lists.newArrayList(),
                            new StageScalingPolicy(1, 1, 2, 1, 1, 0, smap, true))
                    .build();

            IJobClusterDefinition jobClusterDefn = JobTestHelper.generateJobClusterDefinition(clusterName, sInfo);
            JobDefinition jobDefn = JobTestHelper.generateJobDefinition(clusterName, sInfo);
            MantisJobMetadataImpl mantisJobMetaData = new MantisJobMetadataImpl.Builder()
                    .withJobId(jobId)
                    .withSubmittedAt(Instant.now())
                    .withJobState(JobState.Accepted)
                    .withNextWorkerNumToUse(1)
                    .withJobDefinition(jobDefn)
                    .build();

            ActorRef jobActor = system.actorOf(JobActor.props(
                    jobClusterDefn, mantisJobMetaData, jobStoreMock, schedulerMock,
                    lifecycleEventPublisher, CostsCalculator.noop()));

            jobActor.tell(new JobProto.InitJob(probe.getRef()), probe.getRef());
            JobProto.JobInitialized initMsg = probe.expectMsgClass(Duration.ofSeconds(5), JobProto.JobInitialized.class);
            assertEquals(SUCCESS, initMsg.responseCode);

            assertFalse("Expected JobActor to emit log lines during InitJob", messages.isEmpty());
            assertTrue(
                    "Expected 'Stored mantis job' log line to be emitted",
                    messages.stream().anyMatch(m -> m.contains("Stored mantis job")));
            for (String msg : messages) {
                assertTrue(
                        "Expected log line to start with [" + jobId.getId() + "] but was: " + msg,
                        msg.startsWith("[" + jobId.getId() + "] "));
            }
        } finally {
            log4jLogger.removeAppender(appender);
            log4jLogger.setLevel(previousLevel);
        }
    }
}
