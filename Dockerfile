# --- Build Stage ---
FROM node:20-alpine AS builder
WORKDIR /app
COPY package*.json ./
# Install ALL dependencies including dev for any build scripts
RUN npm install

# --- Production Stage ---
FROM node:20-alpine
WORKDIR /app

# Copy only production dependencies
COPY package*.json ./
RUN npm install --omit=dev

# Copy only the source code (ignoring tests via .dockerignore)
COPY src ./src

# Set security context
ENV NODE_ENV=production

# Use the production start command
CMD ["npm", "start"]