// Insert before express.static in Market_monitor_bl/src/server.js.
// Python service must listen on 127.0.0.1:8765 on the same machine.
const channelSpreadHttp = require('http');
for (const route of ['/channel-spreads', '/api/channel-spreads']) {
  app.get(route, (req, res) => {
    const upstream = channelSpreadHttp.get({hostname: '127.0.0.1', port: 8765, path: route, timeout: 5000}, response => {
      res.status(response.statusCode || 502);
      for (const header of ['content-type', 'cache-control']) {
        if (response.headers[header]) res.setHeader(header, response.headers[header]);
      }
      response.pipe(res);
    });
    upstream.on('timeout', () => upstream.destroy(new Error('timeout')));
    upstream.on('error', () => {
      if (!res.headersSent) res.status(503).set('Cache-Control', 'no-store').json({status: 'error', error: '差价服务不可用', rows: []});
      else res.destroy();
    });
  });
}
