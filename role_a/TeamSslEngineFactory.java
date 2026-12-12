package grr;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import org.apache.kafka.common.security.ssl.DefaultSslEngineFactory;

/** Keep server TLS records below the Java Kafka reader's 16 KiB buffer boundary. */
public final class TeamSslEngineFactory extends DefaultSslEngineFactory {
    @Override
    public SSLEngine createServerSslEngine(String peerHost, int peerPort) {
        SSLEngine engine = super.createServerSslEngine(peerHost, peerPort);
        SSLParameters parameters = engine.getSSLParameters();
        parameters.setMaximumPacketSize(1024);
        engine.setSSLParameters(parameters);
        if (engine.getSSLParameters().getMaximumPacketSize() != 1024) throw new IllegalStateException("Unexpected TLS packet size");
        return engine;
    }
}
