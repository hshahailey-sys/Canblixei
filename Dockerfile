FROM node:22-alpine
WORKDIR /app
COPY . /src
RUN mkdir -p /app/server /app/www \
 && cp /src/server.js /app/server/server.js \
 && cp /src/index.html /app/www/index.html \
 && (cp /src/config.js /src/manifest.webmanifest /src/sw.js /src/icon-192.png /src/icon-512.png /app/www/ || true)
ENV PORT=8080 DATA_DIR=/data
EXPOSE 8080
CMD ["node", "server/server.js"]
