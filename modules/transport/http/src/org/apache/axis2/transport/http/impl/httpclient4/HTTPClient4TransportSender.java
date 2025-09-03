/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.axis2.transport.http.impl.httpclient4;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.axis2.AxisFault;
import org.apache.axis2.context.ConfigurationContext;
import org.apache.axis2.context.MessageContext;
import org.apache.axis2.context.OperationContext;
import org.apache.axis2.kernel.http.HTTPConstants;
import org.apache.axis2.transport.http.AbstractHTTPTransportSender;
import org.apache.axis2.transport.http.HTTPSender;
import org.apache.axis2.transport.http.HTTPTransportConstants;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

/**
 * The Class HTTPClient4TransportSender use HC HTTPClient 4.X.
 */
public class HTTPClient4TransportSender extends AbstractHTTPTransportSender {

    /**
     * The default logger.
     */
    private static final Log log = LogFactory.getLog(HTTPClient4TransportSender.class);

    private static final class DeleayedClose implements Runnable {

        private final InputStream inputStream;
        private final int timeout;

        private DeleayedClose(InputStream in, int timeout) {
            this.inputStream = in;
            this.timeout = timeout;
        }

        @Override
        public void run() {
            log.trace("start delayed closing thread");
            long start = System.currentTimeMillis();
            long stop = start + timeout;
            try {
                while (start < stop) {
                    start = System.currentTimeMillis();
                    try {
                        inputStream.available(); //throws IOException if stream is closed. In that case we can just finish this thread.
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        //NO-OP
                    } catch (IOException e) {
                        //available throws an IOException if stream is already closed.
                        log.trace("Stream closed");
                        break;
                    }
                }
            } finally {
                closeSteam(inputStream);
            }
            log.trace("finished delayed closing thread");
        }

    }

    @Override
    public void cleanup(MessageContext msgContext) throws AxisFault {

        log.trace("cleanup() releasing connection");
        OperationContext opContext = msgContext.getOperationContext();
        if (opContext != null) {
            InputStream in = (InputStream) opContext.getProperty(MessageContext.TRANSPORT_IN);
            if (in != null) {
                try {
                    in.available();
                    log.trace("Connection still in use");
                    int timeout = msgContext.getProperty(HTTPConstants.SO_TIMEOUT) != null ? (int) msgContext.getProperty(HTTPConstants.SO_TIMEOUT) : HTTPConstants.DEFAULT_SO_TIMEOUT;
                    timeout = timeout * 2;
                    Thread thread = new Thread(new DeleayedClose(in, timeout), "DeleayedClose-Worker");
                    thread.setDaemon(true);
                    thread.start();
                } catch (IOException e) {
                    log.trace("Stream already closed: " + e.getMessage());
                    closeSteam(in);
                }
            }
        }
        // guard against multiple calls
        msgContext.removeProperty(HTTPConstants.HTTP_METHOD);
    }

    public void setHTTPClientVersion(ConfigurationContext configurationContext) {
        configurationContext.setProperty(HTTPTransportConstants.HTTP_CLIENT_VERSION,
            HTTPTransportConstants.HTTP_CLIENT_4_X_VERSION);
    }


    @Override
    protected HTTPSender createHTTPSender() {
        return new HTTPSenderImpl();
    }

    private static void closeSteam(InputStream inputStream) {
        try {
            if (log.isTraceEnabled()) {
                log.trace("Closing InputStream " + inputStream, new Throwable("DEBUG-FRAME"));
            }
            inputStream.close();
        } catch (IOException e) {
            //NO-OP
        }
    }


}
