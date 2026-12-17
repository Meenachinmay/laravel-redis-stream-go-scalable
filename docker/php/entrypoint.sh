#!/bin/sh
set -e

# Cache config, routes and views now, when the container's environment exists.
# (At image build time the variables from docker-compose aren't there yet.)
php artisan config:cache --quiet
php artisan route:cache --quiet
php artisan view:cache --quiet

exec "$@"
