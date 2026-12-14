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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.mantisrx.server.master.domain.JobId;
import java.util.ArrayList;
import java.util.List;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

public class JobLoggerTest {

    @Test
    public void prefixesAllLogLevelsAndPreservesExceptions() {
        Logger delegate = mock(Logger.class);
        when(delegate.getName()).thenReturn("io.mantisrx.master.jobcluster.job.JobActor");
        when(delegate.isInfoEnabled()).thenReturn(true);

        JobLogger jobLogger = new JobLogger(delegate, JobId.fromId("test-cluster-1").get());
        RuntimeException failure = new RuntimeException("boom");
        Marker marker = MarkerFactory.getMarker("TEST_MARKER");

        assertEquals("io.mantisrx.master.jobcluster.job.JobActor", jobLogger.getName());
        assertTrue(jobLogger.isInfoEnabled());

        jobLogger.trace("trace msg {}", 1);
        jobLogger.debug("debug msg {} {}", 1, 2);
        jobLogger.info("Stored mantis job");
        jobLogger.warn("warn {}", "detail", failure);
        jobLogger.error("Exception initializing job", failure);
        jobLogger.info(marker, "marked {}", "event");

        verify(delegate).trace("[test-cluster-1] trace msg {}", 1);
        verify(delegate).debug("[test-cluster-1] debug msg {} {}", 1, 2);
        verify(delegate).info("[test-cluster-1] Stored mantis job");
        verify(delegate).warn("[test-cluster-1] warn {}", "detail", failure);
        verify(delegate).error("[test-cluster-1] Exception initializing job", failure);
        verify(delegate).info(marker, "[test-cluster-1] marked {}", "event");
    }

    @Test
    public void integratesWithSlf4jLog4jFormattingAndThrowableCapture() {
        String loggerName = JobLoggerTest.class.getName() + ".appenderTest";
        org.apache.log4j.Logger log4jLogger = org.apache.log4j.Logger.getLogger(loggerName);
        Level previousLevel = log4jLogger.getLevel();
        log4jLogger.setLevel(Level.DEBUG);

        List<LoggingEvent> events = new ArrayList<>();
        AppenderSkeleton appender = new AppenderSkeleton() {
            @Override
            protected void append(LoggingEvent event) {
                events.add(event);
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
            Logger slf4jDelegate = LoggerFactory.getLogger(loggerName);
            JobLogger jobLogger = new JobLogger(slf4jDelegate, "sample-job-42");
            IllegalStateException boom = new IllegalStateException("failure");

            jobLogger.info("Stored mantis job");
            jobLogger.info("Scaling stage {} to {} workers", 1, 3);
            jobLogger.error("Error storing job", boom);

            assertEquals(3, events.size());
            assertEquals("[sample-job-42] Stored mantis job", events.get(0).getRenderedMessage());
            assertEquals("[sample-job-42] Scaling stage 1 to 3 workers", events.get(1).getRenderedMessage());
            assertEquals("[sample-job-42] Error storing job", events.get(2).getRenderedMessage());
            assertNotNull(events.get(2).getThrowableInformation());
            assertEquals(boom, events.get(2).getThrowableInformation().getThrowable());
        } finally {
            log4jLogger.removeAppender(appender);
            log4jLogger.setLevel(previousLevel);
        }
    }
}
