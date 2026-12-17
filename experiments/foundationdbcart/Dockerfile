FROM golang:1.27.5
COPY .local/*.deb /tmp/
COPY .local/fdbserver.aarch64 /usr/bin/fdbserver
RUN dpkg-deb -x /tmp/*.deb / && chmod +x /usr/bin/fdbserver && ldconfig && fdbcli --version && fdbserver --version
