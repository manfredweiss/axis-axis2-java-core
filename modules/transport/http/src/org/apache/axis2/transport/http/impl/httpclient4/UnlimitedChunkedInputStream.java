package org.apache.axis2.transport.http.impl.httpclient4;


import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

/**
 *
 */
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
				if (log.isTraceEnabled()) {
					log.trace("Bytes read: " + n + " bytes");
					log.trace("Chunk read: " + new String(chunk, StandardCharsets.UTF_8));
				}
				queue.put(chunk);
			}
		} catch (IOException | InterruptedException ignored) {
			log.error(ignored.getMessage(), ignored);
		} finally {
			try {
				queue.put(EOF_MARKER);
			} catch (InterruptedException ignored) {}
			close();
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
				currentChunk = queue.take();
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
	public void close() {
		log.info("Closing unlimited chunked stream");
		closed = true;
		try {
			source.close();
		} catch (IOException e) {
			//ignored
		}
	}

}
