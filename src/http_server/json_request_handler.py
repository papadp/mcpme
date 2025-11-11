import logging

import tornado


class JsonRequestHandler(tornado.web.RequestHandler):
    def set_default_headers(self):
        # if self.application.settings.get('debug'): # debug mode is True
        self.set_dev_cors_headers()

    def set_dev_cors_headers(self):
        # For development only
        # Not safe for production
        origin = self.request.headers.get('Origin', '*') # use current requesting origin
        self.set_header("Access-Control-Allow-Origin", origin)
        self.set_header("Access-Control-Allow-Headers", "*, content-type, authorization, x-requested-with, x-xsrftoken, x-csrftoken")
        self.set_header('Access-Control-Allow-Methods', 'POST, GET, OPTIONS, DELETE, PUT, PATCH')
        self.set_header('Access-Control-Expose-Headers', 'content-type, location, *, set-cookie')
        self.set_header('Access-Control-Request-Headers', '*')
        self.set_header('Access-Control-Allow-Credentials', 'true')

        self.set_header("Content-Type", 'application/json')

    def options(self, *args, **kwargs):
        # also set a 204 status code for OPTIONS request
        if self.application.settings.get('debug'):
            self.set_status(204)
        else:
            # perhaps do some checks in production mode
            # before setting the status code
            # ...
            self.set_status(204)
        self.finish()

    def prepare(self, *args, **kwargs):
        super(JsonRequestHandler, self).prepare(*args, **kwargs)
        self.json_data = None
        if self.request.body:
            try:
                self.json_data = tornado.escape.json_decode(self.request.body)
            except ValueError:
                # TODO: handle the error
                pass

    def get_argument(self, arg, default=None):
        # TODO: there's more arguments in the default get_argument() call
        # TODO: handle other method types
        if self.request.method in ['POST', 'PUT'] and self.json_data:
            return self.json_data.get(arg, default)
        else:
            return super(JsonRequestHandler, self).get_argument(arg, default)

    def write_error(self, status_code, **kwargs):
        if "error_type" not in kwargs:
            return super().write_error(status_code, **kwargs)

        self.set_status(status_code)
        self.write({"error": kwargs["error_str"], "error_type": kwargs["error_type"]})

    async def _on_exception(self, exception: Exception):
        self.write_error(
            500,
            # ErrorData.get_status_code_from_exception(exception),
            error_type=type(exception).__name__, error_str=exception.args)

    async def _get(self, *args, **kwargs):
        logging.error("_GET() default -> 405")
        self.set_status(405)

    async def get(self, *args, **kwargs):
        try:
            await self._get(*args, **kwargs)

        except Exception as e:
            logging.exception("Exception")
            await self._on_exception(e)

    async def _post(self, *args, **kwargs):
        pass

    async def post(self, *args, **kwargs):
        try:
            await self._post(*args, **kwargs)

        except Exception as e:
            logging.exception("Exception")
            await self._on_exception(e)

