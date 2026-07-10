# ----------------------------
# Base image
# ----------------------------
    FROM node:18-alpine

    # ----------------------------
    # Set working directory
    # ----------------------------
    WORKDIR /app
    
    # ----------------------------
    # Install dependencies
    # ----------------------------
    COPY package*.json ./
    RUN npm ci --only=production
    
    # ----------------------------
    # Copy source code
    # ----------------------------
    COPY src ./src
    
    # ----------------------------
    # Expose port (HTTP + WS)
    # ----------------------------
    EXPOSE 8003
    
    
    # ----------------------------
    # Start server
    # ----------------------------
    CMD ["node", "src/server.js"]
    