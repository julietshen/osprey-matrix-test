// transform.js
function transformMatrixEventToOsprey(ev, meta = {}) {
  // ev is a Matrix event object delivered by Synapse appservice transaction
  const content = ev.content || {};
  const envelope = {
    source: 'matrix',
    source_event_id: ev.event_id || null,
    room_id: ev.room_id || null,
    actor: ev.sender || null,
    event_type: ev.type || null,
    msgtype: content.msgtype || null,
    body: content.body || null,
    formatted_body: content.formatted_body || null,
    origin_ts: ev.origin_server_ts || null,
    raw: ev,
    media: extractMedia(content),
    metadata: Object.assign({}, meta)
  };
  return envelope;
}

function extractMedia(content) {
  if (!content) return [];
  // handle m.image, m.file, etc. using mxc URIs
  const mxc = content.url || content.file?.url || null;
  if (mxc) {
    return [{ mxcs: mxc }];
  }
  return [];
}

module.exports = { transformMatrixEventToOsprey };
