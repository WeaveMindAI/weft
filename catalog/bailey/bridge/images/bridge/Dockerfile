FROM node:26-alpine

# Node 26 = active LTS since October 2026. Baileys requires Node >= 20,
# pnpm 11 requires Node >= 22. pnpm comes from npm: Node ships no
# corepack since 25.
# Both versions pinned: `pnpm@latest` in a Dockerfile is a build-
# reproducibility bug regardless of which version it points at
# right now.
RUN npm install --global pnpm@11.29.1

WORKDIR /app

COPY . .

ENV CI=true
RUN rm -rf node_modules && pnpm install --prod

# PORT is set by the bridge node's Rust spec (BRIDGE_PORT = 8090)
# whenever weft runs the image; the JS default is 8090 too, for a
# plain `docker run` by hand. No Dockerfile ENV, so the spec stays
# the one source of truth.
ENV AUTH_DIR=/data/auth

EXPOSE 8090

CMD ["node", "src/index.js"]
