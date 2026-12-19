FROM node:22-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY server.js ./
ENV PORT=9080
EXPOSE 9080
CMD ["node", "server.js"]
