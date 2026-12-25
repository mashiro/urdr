import at.forsyte.apalache.shai.v1.RpcServer;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionService;
import java.net.InetSocketAddress;
import org.slf4j.LoggerFactory;

// The Apalache CLI accepts a port but listens on every network interface.
// Keep the checker and its unauthenticated RPC API local to this machine.
class Checker {
    public static void main(String[] args) {
        // The parent keeps this pipe open until it exits, even on interruption.
        Thread.startVirtualThread(() -> {
            try {
                System.in.read();
            } catch (java.io.IOException closed) {
                // The parent has gone away.
            }
            System.exit(1);
        });
        ((Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).setLevel(Level.WARN);
        var checker = new RpcServer(Integer.parseInt(args[0])) {
            @Override
            public NettyServerBuilder builder() {
                return NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port()))
                        .addService(ProtoReflectionService.newInstance())
                        .maxInboundMessageSize(1 << 30);
            }
        };
        checker.main(new String[0]);
    }
}
