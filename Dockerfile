FROM node:22-slim
WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev
COPY lib lib
COPY services services
COPY public public
COPY start.js .
RUN mkdir -p /data
ENV DATA_DIR=/data PORT=8080
EXPOSE 8080
CMD ["node", "start.js"]
