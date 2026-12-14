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

import io.mantisrx.server.master.domain.JobId;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.Marker;

/**
 * SLF4J {@link Logger} wrapper that automatically prefixes every log line with the job's {@link JobId}.
 */
final class JobLogger implements Logger {

    private final Logger delegate;
    private final String prefix;

    JobLogger(Logger delegate, JobId jobId) {
        this(delegate, Objects.requireNonNull(jobId, "jobId").getId());
    }

    JobLogger(Logger delegate, String jobId) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        String normalizedJobId = Objects.requireNonNull(jobId, "jobId").replace("{}", "");
        this.prefix = "[" + normalizedJobId + "] ";
    }

    private String withPrefix(String format) {
        return prefix + format;
    }

    @Override
    public String getName() {
        return delegate.getName();
    }

    @Override
    public boolean isTraceEnabled() {
        return delegate.isTraceEnabled();
    }

    @Override
    public void trace(String msg) {
        delegate.trace(withPrefix(msg));
    }

    @Override
    public void trace(String format, Object arg) {
        delegate.trace(withPrefix(format), arg);
    }

    @Override
    public void trace(String format, Object arg1, Object arg2) {
        delegate.trace(withPrefix(format), arg1, arg2);
    }

    @Override
    public void trace(String format, Object... arguments) {
        delegate.trace(withPrefix(format), arguments);
    }

    @Override
    public void trace(String msg, Throwable t) {
        delegate.trace(withPrefix(msg), t);
    }

    @Override
    public boolean isTraceEnabled(Marker marker) {
        return delegate.isTraceEnabled(marker);
    }

    @Override
    public void trace(Marker marker, String msg) {
        delegate.trace(marker, withPrefix(msg));
    }

    @Override
    public void trace(Marker marker, String format, Object arg) {
        delegate.trace(marker, withPrefix(format), arg);
    }

    @Override
    public void trace(Marker marker, String format, Object arg1, Object arg2) {
        delegate.trace(marker, withPrefix(format), arg1, arg2);
    }

    @Override
    public void trace(Marker marker, String format, Object... argArray) {
        delegate.trace(marker, withPrefix(format), argArray);
    }

    @Override
    public void trace(Marker marker, String msg, Throwable t) {
        delegate.trace(marker, withPrefix(msg), t);
    }

    @Override
    public boolean isDebugEnabled() {
        return delegate.isDebugEnabled();
    }

    @Override
    public void debug(String msg) {
        delegate.debug(withPrefix(msg));
    }

    @Override
    public void debug(String format, Object arg) {
        delegate.debug(withPrefix(format), arg);
    }

    @Override
    public void debug(String format, Object arg1, Object arg2) {
        delegate.debug(withPrefix(format), arg1, arg2);
    }

    @Override
    public void debug(String format, Object... arguments) {
        delegate.debug(withPrefix(format), arguments);
    }

    @Override
    public void debug(String msg, Throwable t) {
        delegate.debug(withPrefix(msg), t);
    }

    @Override
    public boolean isDebugEnabled(Marker marker) {
        return delegate.isDebugEnabled(marker);
    }

    @Override
    public void debug(Marker marker, String msg) {
        delegate.debug(marker, withPrefix(msg));
    }

    @Override
    public void debug(Marker marker, String format, Object arg) {
        delegate.debug(marker, withPrefix(format), arg);
    }

    @Override
    public void debug(Marker marker, String format, Object arg1, Object arg2) {
        delegate.debug(marker, withPrefix(format), arg1, arg2);
    }

    @Override
    public void debug(Marker marker, String format, Object... arguments) {
        delegate.debug(marker, withPrefix(format), arguments);
    }

    @Override
    public void debug(Marker marker, String msg, Throwable t) {
        delegate.debug(marker, withPrefix(msg), t);
    }

    @Override
    public boolean isInfoEnabled() {
        return delegate.isInfoEnabled();
    }

    @Override
    public void info(String msg) {
        delegate.info(withPrefix(msg));
    }

    @Override
    public void info(String format, Object arg) {
        delegate.info(withPrefix(format), arg);
    }

    @Override
    public void info(String format, Object arg1, Object arg2) {
        delegate.info(withPrefix(format), arg1, arg2);
    }

    @Override
    public void info(String format, Object... arguments) {
        delegate.info(withPrefix(format), arguments);
    }

    @Override
    public void info(String msg, Throwable t) {
        delegate.info(withPrefix(msg), t);
    }

    @Override
    public boolean isInfoEnabled(Marker marker) {
        return delegate.isInfoEnabled(marker);
    }

    @Override
    public void info(Marker marker, String msg) {
        delegate.info(marker, withPrefix(msg));
    }

    @Override
    public void info(Marker marker, String format, Object arg) {
        delegate.info(marker, withPrefix(format), arg);
    }

    @Override
    public void info(Marker marker, String format, Object arg1, Object arg2) {
        delegate.info(marker, withPrefix(format), arg1, arg2);
    }

    @Override
    public void info(Marker marker, String format, Object... arguments) {
        delegate.info(marker, withPrefix(format), arguments);
    }

    @Override
    public void info(Marker marker, String msg, Throwable t) {
        delegate.info(marker, withPrefix(msg), t);
    }

    @Override
    public boolean isWarnEnabled() {
        return delegate.isWarnEnabled();
    }

    @Override
    public void warn(String msg) {
        delegate.warn(withPrefix(msg));
    }

    @Override
    public void warn(String format, Object arg) {
        delegate.warn(withPrefix(format), arg);
    }

    @Override
    public void warn(String format, Object... arguments) {
        delegate.warn(withPrefix(format), arguments);
    }

    @Override
    public void warn(String format, Object arg1, Object arg2) {
        delegate.warn(withPrefix(format), arg1, arg2);
    }

    @Override
    public void warn(String msg, Throwable t) {
        delegate.warn(withPrefix(msg), t);
    }

    @Override
    public boolean isWarnEnabled(Marker marker) {
        return delegate.isWarnEnabled(marker);
    }

    @Override
    public void warn(Marker marker, String msg) {
        delegate.warn(marker, withPrefix(msg));
    }

    @Override
    public void warn(Marker marker, String format, Object arg) {
        delegate.warn(marker, withPrefix(format), arg);
    }

    @Override
    public void warn(Marker marker, String format, Object arg1, Object arg2) {
        delegate.warn(marker, withPrefix(format), arg1, arg2);
    }

    @Override
    public void warn(Marker marker, String format, Object... arguments) {
        delegate.warn(marker, withPrefix(format), arguments);
    }

    @Override
    public void warn(Marker marker, String msg, Throwable t) {
        delegate.warn(marker, withPrefix(msg), t);
    }

    @Override
    public boolean isErrorEnabled() {
        return delegate.isErrorEnabled();
    }

    @Override
    public void error(String msg) {
        delegate.error(withPrefix(msg));
    }

    @Override
    public void error(String format, Object arg) {
        delegate.error(withPrefix(format), arg);
    }

    @Override
    public void error(String format, Object arg1, Object arg2) {
        delegate.error(withPrefix(format), arg1, arg2);
    }

    @Override
    public void error(String format, Object... arguments) {
        delegate.error(withPrefix(format), arguments);
    }

    @Override
    public void error(String msg, Throwable t) {
        delegate.error(withPrefix(msg), t);
    }

    @Override
    public boolean isErrorEnabled(Marker marker) {
        return delegate.isErrorEnabled(marker);
    }

    @Override
    public void error(Marker marker, String msg) {
        delegate.error(marker, withPrefix(msg));
    }

    @Override
    public void error(Marker marker, String format, Object arg) {
        delegate.error(marker, withPrefix(format), arg);
    }

    @Override
    public void error(Marker marker, String format, Object arg1, Object arg2) {
        delegate.error(marker, withPrefix(format), arg1, arg2);
    }

    @Override
    public void error(Marker marker, String format, Object... arguments) {
        delegate.error(marker, withPrefix(format), arguments);
    }

    @Override
    public void error(Marker marker, String msg, Throwable t) {
        delegate.error(marker, withPrefix(msg), t);
    }
}
