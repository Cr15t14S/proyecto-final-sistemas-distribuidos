FROM rabbitmq:3.13-management

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY init-broker.sh /usr/local/bin/init-broker.sh
RUN sed -i 's/\r$//' /usr/local/bin/init-broker.sh && chmod +x /usr/local/bin/init-broker.sh

EXPOSE 5672 15672

ENTRYPOINT ["/usr/local/bin/init-broker.sh"]