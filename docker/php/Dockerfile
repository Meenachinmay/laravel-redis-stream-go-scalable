# Two images from the same code:
#   target "fpm"    → php-fpm (app), queue:work (queue), sim:collect (collector), reverb:start (reverb)
#   target "octane" → Laravel Octane on Swoole (octane)

# ---- PHP runtime shared by every Laravel role ----
FROM php:8.4-fpm-alpine AS runtime

# phpredis: the C Redis client (much faster than predis).
# pcntl: lets queue:work and reverb stop gracefully on SIGTERM.
RUN apk add --no-cache --virtual .build-deps $PHPIZE_DEPS linux-headers \
 && pecl install redis \
 && docker-php-ext-enable redis \
 && docker-php-ext-install pcntl opcache \
 && apk del .build-deps

COPY --from=composer:2 /usr/bin/composer /usr/bin/composer
COPY docker/php/php.ini /usr/local/etc/php/conf.d/zz-app.ini
COPY docker/php/fpm-pool.conf /usr/local/etc/php-fpm.d/zz-pool.conf
COPY docker/php/entrypoint.sh /usr/local/bin/entrypoint
RUN chmod +x /usr/local/bin/entrypoint

ENV COMPOSER_ALLOW_SUPERUSER=1
WORKDIR /var/www/html

# ---- The same runtime plus Swoole, the server Octane runs on ----
# Swoole 6 needs OpenSSL headers to build (PHP already ships the runtime library).
# Brotli/zstd response compression is off: Octane doesn't need it.
FROM runtime AS runtime-swoole
RUN apk add --no-cache libstdc++ \
 && apk add --no-cache --virtual .build-deps $PHPIZE_DEPS linux-headers openssl-dev \
 && pecl install --configureoptions 'enable-brotli="no" enable-zstd="no"' swoole \
 && docker-php-ext-enable swoole \
 && apk del .build-deps

# ---- The application, built once and copied into both images ----
FROM runtime AS code

# Dependencies first, so this layer stays cached until composer.lock changes.
COPY laravel/composer.json laravel/composer.lock ./
RUN composer install --no-dev --no-scripts --no-autoloader --prefer-dist --no-interaction --no-progress

# The code is baked into the image (no bind mount): production-like, and fast on macOS.
# After changing PHP code: docker compose up -d --build
COPY laravel/ ./
RUN mkdir -p storage/logs storage/framework/cache/data storage/framework/sessions storage/framework/views bootstrap/cache \
 && composer dump-autoload --optimize --no-dev --no-interaction \
 && chown -R www-data:www-data storage bootstrap/cache

# ---- PHP-FPM (one request per process; Laravel boots on every request) ----
FROM runtime AS fpm
COPY --from=code --chown=www-data:www-data /var/www/html /var/www/html
USER www-data
ENTRYPOINT ["entrypoint"]
CMD ["php-fpm"]

# ---- Octane on Swoole (Laravel boots once per worker and stays in memory) ----
FROM runtime-swoole AS octane
# Octane runs under the PHP CLI, where OPcache is off by default. With it on, the 16
# forked workers share one copy of the compiled code instead of compiling their own.
RUN echo "opcache.enable_cli = 1" > /usr/local/etc/php/conf.d/zz-octane.ini
COPY --from=code --chown=www-data:www-data /var/www/html /var/www/html
USER www-data
ENTRYPOINT ["entrypoint"]
CMD ["php", "artisan", "octane:start", "--server=swoole", "--host=0.0.0.0", "--port=8000"]
