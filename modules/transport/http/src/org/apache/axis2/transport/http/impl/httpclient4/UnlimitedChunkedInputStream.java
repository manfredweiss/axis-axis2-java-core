/**
 *
 */
package org.apache.axis2.transport.http.impl.httpclient4;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class UnlimitedChunkedInputStream extends InputStream {

	private static final Log log = LogFactory.getLog(UnlimitedChunkedInputStream.class);

	private final InputStream source;
	private final BlockingQueue<byte[]> queue = new LinkedBlockingQueue<>();
	private volatile boolean closed = false;

	private byte[] currentChunk = null;
	private int chunkPos = 0, chunkLen = 0;

	private static final byte[] EOF_MARKER = new byte[0]; // signals end

	public UnlimitedChunkedInputStream(InputStream source, int chunkSize) {
		this.source = source;
		Thread worker = new Thread(() -> fillBuffer(chunkSize), "UnlimitedChunkedInputStream-Worker");
		worker.setDaemon(true);
		worker.start();
	}

	private void fillBuffer(int chunkSize) {
		try (source) {
			byte[] buf = new byte[chunkSize];
			int n;
			while ((n = source.read(buf)) != -1) {
				byte[] chunk = (n == buf.length) ? buf.clone() : java.util.Arrays.copyOf(buf, n);
				synchronized (queue) {
					queue.put(chunk);
					queue.notifyAll();
				}
			}
		} catch (IOException | InterruptedException ignored) {
			log.error(ignored, ignored);
		} finally {
			try {
				log.trace("EOF");
				synchronized (queue) {
					queue.put(EOF_MARKER);
					queue.notifyAll();
				}
			} catch (InterruptedException ignored) {}
			try {
				this.close();
			} catch (IOException e) {
				//ignore
			}
		}
	}

	@Override
	public int read() throws IOException {
		if (!ensureChunk()) return -1;
		return currentChunk[chunkPos++] & 0xFF;
	}

	@Override
	public int read(byte[] b, int off, int len) throws IOException {
		if (b == null) throw new NullPointerException();
		if (off < 0 || len < 0 || off + len > b.length) throw new IndexOutOfBoundsException();

		if (!ensureChunk()) return -1;

		int bytesRead = 0;
		while (len > 0 && ensureChunk()) {
			int toCopy = Math.min(len, chunkLen - chunkPos);
			System.arraycopy(currentChunk, chunkPos, b, off, toCopy);
			off += toCopy;
			len -= toCopy;
			bytesRead += toCopy;
			chunkPos += toCopy;
		}
		return bytesRead == 0 ? -1 : bytesRead;
	}


	private boolean ensureChunk() throws IOException {
		while (currentChunk == null || chunkPos >= chunkLen) {
			try {
				synchronized (queue) {
					log.trace("Queue Lenght: " + queue.size());
					while (queue.isEmpty() && !closed) {
						queue.wait(1000);
					}
					if (closed && queue.isEmpty()) {
						return false;
					}
					currentChunk = queue.take();
				}
				if (currentChunk == null) {
					log.trace("NULL");
				}
				if (currentChunk == EOF_MARKER) {
					currentChunk = null;
					return false;
				}
				chunkPos = 0;
				chunkLen = currentChunk.length;
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IOException("Interrupted", e);
			}
		}
		return true;
	}


	@Override
	public int available() throws IOException {
		if (closed) {
			throw new IOException("Stream closed");
		}
		return 0;
	}

	@Override
	public void close() throws IOException {
		synchronized (queue) {
			log.trace("close()");
			closed = true;
			source.close();
			queue.notifyAll();
		}

	}

}
