import math
from amt_feature_service import event_time, next_stream_id, stream_id


def update_state(state, first, tail, entries, now, zone):
    state=dict(state or dict(cursor='0-0',epoch=0,coverage_start=None,covered_through=None,gaps=[]))
    state['gaps']=[list(g) for g in state['gaps']]
    if not first:
        if state.get('missing_since') is None:
            state['missing_since']=state.get('checked_at',now)
    else:
        if state.get('missing_since') is not None:
            state['gaps'].append([state.pop('missing_since'),now])
        reset=bool(tail and stream_id(tail[0][0])<stream_id(state['cursor']))
        if reset or state['cursor']!='0-0' and stream_id(first[0][0])>stream_id(state['cursor']):
            state['gaps'].append([state.get('checked_at',state.get('covered_through') or now),now])
        if reset:
            state.update(cursor='0-0',epoch=state.get('epoch',0)+1)
            entries=[]  # next poll rereads lower IDs
    points=[]
    for eid,fields in entries:
        state['cursor']=eid
        try:
            r,p=float(fields['ts']),float(fields['price'])
            e=event_time(fields['market_time'],r,zone)
            if not all(math.isfinite(x) for x in (r,p,e)) or p<=0 or r>now+5 or e>r+5:
                raise ValueError('invalid price path record')
        except (KeyError,ValueError,TypeError,OverflowError):
            try:
                invalid_at=float(fields.get('ts',now))
                if not math.isfinite(invalid_at):
                    invalid_at=now
            except (ValueError,TypeError):
                invalid_at=now
            state['gaps'].append([min(state.get('checked_at',invalid_at),invalid_at,now),now])
            continue
        if state['coverage_start'] is None:
            state['coverage_start']=r
        points.append((f"{state.get('epoch',0)}:{eid}",e,r,p))
    if first and tail and stream_id(state['cursor'])>=stream_id(tail[0][0]):
        state['covered_through']=now
    state['checked_at']=now
    return state,points


def poll_paths(store,r,names,now,zone):
    import json
    from psycopg2.extras import execute_values
    db=store.db
    with db.cursor() as c:
        c.execute('SELECT feed_name,state FROM amt_research_stream_state WHERE feed_name=ANY(%s)',(names,))
        states=dict(c.fetchall())
        for offset in range(0,len(names),100):
            chunk=names[offset:offset+100]
            pipe=r.pipeline(transaction=False)
            for name in chunk:
                prefix,symbol=name.rsplit(':',1)
                key=f'{prefix}:tos:{symbol}'
                pipe.xrange(key,count=1)
                pipe.xrevrange(key,count=1)
                pipe.xrange(key,min=next_stream_id(states.get(name,{}).get('cursor','0-0')),count=2000)
            results=pipe.execute()
            for i,name in enumerate(chunk):
                state,points=update_state(states.get(name),*results[3*i:3*i+3],now,zone)
                if points:
                    execute_values(c,'INSERT INTO amt_event_paths(feed_name,source_id,market_time,received_at,price) VALUES %s ON CONFLICT DO NOTHING',
                                   [(name,*point) for point in points],page_size=1000)
                c.execute('''INSERT INTO amt_research_stream_state VALUES (%s,%s)
                    ON CONFLICT(feed_name) DO UPDATE SET state=excluded.state''',(name,json.dumps(state)))
    db.commit()
