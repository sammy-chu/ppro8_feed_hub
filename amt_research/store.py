from datetime import datetime, timezone
import json
from pathlib import Path
import time

from .models import HORIZONS, VERSION, session


def utc(ts):
    return datetime.fromtimestamp(ts,timezone.utc)


class Store:
    def __init__(self,db,prefix):
        self.db,self.prefix=db,prefix

    def initialize(self):
        with self.db.cursor() as c:
            c.execute((Path(__file__).parent/'schema.sql').read_text(encoding='utf-8'))
        self.db.commit()

    def collect(self,limit=500):
        with self.db.cursor() as c:
            # No retrospective reconstruction from current features.
            c.execute('''INSERT INTO amt_research_collected(source_event_id,status)
                SELECT e.id,'LEGACY_NO_FROZEN_SNAPSHOT' FROM amt_events e
                LEFT JOIN amt_research_collected x ON x.source_event_id=e.id
                WHERE left(e.name,length(%s))=%s AND e.event->'research' IS NULL
                AND x.source_event_id IS NULL
                ON CONFLICT DO NOTHING''',(self.prefix+':',self.prefix+':'))
            c.execute('''SELECT e.id,e.name,e.event FROM amt_events e
                LEFT JOIN amt_research_collected x ON x.source_event_id=e.id
                WHERE x.source_event_id IS NULL AND e.event ? 'research' AND left(e.name,length(%s))=%s
                ORDER BY e.id LIMIT %s''',(self.prefix+':',self.prefix+':',limit))
            records=c.fetchall()
            for eid,name,event in records:
                f=event.get('research') or {}
                if f.get('version')!=VERSION or not f.get('event_price'):
                    c.execute('INSERT INTO amt_research_collected VALUES (%s,%s,clock_timestamp()) ON CONFLICT DO NOTHING',(eid,'INVALID_FROZEN_SNAPSHOT'))
                    continue
                available=time.time()
                quality=dict(f['data_quality'])
                if available-f['confirmed_at']>60 or f['confirmed_at']-f['event_time']>60 or f['feature_asof']>f['confirmed_at']:
                    quality.update(ready=False,research_reason='signal_delayed_or_time_order_invalid')
                profile=f.get('reference_profile') or {}
                if event['type']=='poc_migration':
                    profile=dict(poc=event.get('before'))
                developing=f['feature_snapshot'].get('profile_60m') or {}
                session_type,date=session(available)
                frozen=dict(f,migration_source=event.get('migration_source'),raw_event=event)
                event_id=f"{name}:{event['type']}:{f['event_time']}:{f['source_cursor']}"
                row=dict(event_id=event_id,source_event_id=eid,feed_name=name,symbol=name.rsplit(':',1)[-1],event_type=event['type'],
                    direction=f['direction'],market_state=f['feature_snapshot'].get('market_state',{}).get('phase'),
                    event_time=utc(f['event_time']),confirmed_at=utc(f['confirmed_at']),available_at=utc(available),event_price=f['event_price'],
                    session_type=session_type,trading_date=date,parent_event_id=f"{name}:{f['parent_event_id']}" if f.get('parent_event_id') else None,
                    reference_poc=profile.get('poc'),reference_vah=profile.get('vah'),reference_val=profile.get('val'),
                    developing_poc=developing.get('poc'),developing_vah=developing.get('vah'),developing_val=developing.get('val'),
                    feature_snapshot=json.dumps(f['feature_snapshot']),data_quality=json.dumps(quality),frozen_context=json.dumps(frozen),
                    feature_version=f['feature_version'],detector_version=f['detector_version'])
                columns=','.join(row)
                c.execute(f'INSERT INTO amt_event_samples ({columns}) VALUES ({",".join(["%s"]*len(row))}) ON CONFLICT DO NOTHING RETURNING sample_id',tuple(row.values()))
                inserted=c.fetchone()
                if inserted:
                    for horizon in HORIZONS:
                        c.execute('INSERT INTO amt_event_outcomes(sample_id,horizon_seconds,outcome_status) VALUES (%s,%s,%s)',
                                  (inserted[0],horizon,'PENDING' if quality.get('ready') else 'INVALID'))
                c.execute('INSERT INTO amt_research_collected VALUES (%s,%s,clock_timestamp()) ON CONFLICT DO NOTHING',(eid,'COLLECTED'))
        self.db.commit()
        return len(records)

    def active_names(self):
        with self.db.cursor() as c:
            c.execute('''SELECT DISTINCT s.feed_name FROM amt_event_samples s JOIN amt_event_outcomes o USING(sample_id)
                WHERE o.outcome_status='PENDING' AND left(s.feed_name,length(%s))=%s''',(self.prefix+':',self.prefix+':'))
            return [r[0] for r in c.fetchall()]

    def match_controls(self):
        with self.db.cursor() as c:
            c.execute('''INSERT INTO amt_control_samples(event_sample_id,control_sample_id,method)
                SELECT e.sample_id,matched.sample_id,'same_symbol_session_prior_30m_price10pct_volatility2x_activity2x_v1'
                FROM amt_event_samples e
                CROSS JOIN LATERAL (
                    SELECT s.sample_id FROM amt_event_samples s
                    WHERE s.feed_name=e.feed_name AND s.event_type='research_control'
                    AND s.session_type=e.session_type AND s.trading_date=e.trading_date
                    AND s.available_at<e.available_at AND s.available_at>=e.available_at-interval '30 minutes'
                    AND (s.data_quality->>'ready')::boolean AND (e.data_quality->>'ready')::boolean
                    AND s.event_price/e.event_price BETWEEN 0.9 AND 1.1
                    AND (s.feature_snapshot#>>'{market_state,metrics,atr}')::float / NULLIF(s.event_price,0)
                      / NULLIF((e.feature_snapshot#>>'{market_state,metrics,atr}')::float / e.event_price,0) BETWEEN 0.5 AND 2
                    AND (s.feature_snapshot#>>'{activity_60s,volume}')::float
                      / NULLIF((e.feature_snapshot#>>'{activity_60s,volume}')::float,0) BETWEEN 0.5 AND 2
                    ORDER BY s.available_at DESC LIMIT 1
                ) matched
                WHERE e.direction<>0 AND left(e.feed_name,length(%s))=%s
                ON CONFLICT DO NOTHING''',(self.prefix+':',self.prefix+':'))
        self.db.commit()

    def finalize(self,now):
        from psycopg2.extras import RealDictCursor
        from .outcomes import calculate
        with self.db.cursor(cursor_factory=RealDictCursor) as c:
            c.execute('''SELECT s.*,o.horizon_seconds FROM amt_event_samples s JOIN amt_event_outcomes o USING(sample_id)
                WHERE o.outcome_status='PENDING' AND s.available_at+o.horizon_seconds*interval '1 second'<=%s
                AND left(s.feed_name,length(%s))=%s ORDER BY s.available_at LIMIT 500''',(utc(now),self.prefix+':',self.prefix+':'))
            due=c.fetchall()
            for sample in due:
                sample=dict(sample)
                sample['available_at']=sample['available_at'].timestamp()
                deadline=sample['available_at']+sample['horizon_seconds']
                c.execute('SELECT state FROM amt_research_stream_state WHERE feed_name=%s',(sample['feed_name'],))
                record=c.fetchone()
                state=record['state'] if record else {}
                if (state.get('covered_through') or 0)<deadline and now<deadline+120:
                    continue
                c.execute('''SELECT source_id AS id,received_at AS r,market_time AS e,price AS p
                    FROM amt_event_paths WHERE feed_name=%s AND received_at BETWEEN %s AND %s''',
                          (sample['feed_name'],sample['available_at'],deadline))
                result=calculate(sample,c.fetchall(),state,sample['horizon_seconds'],now)
                result['details']['research_version']=VERSION
                result['details'].setdefault('outcome_version','m4.1.1')
                result['details']=json.dumps(result['details'])
                fields=','.join(f'{k}=%s' for k in result)
                c.execute(f'UPDATE amt_event_outcomes SET {fields},calculated_at=clock_timestamp() WHERE sample_id=%s AND horizon_seconds=%s AND outcome_status=%s',
                          (*result.values(),sample['sample_id'],sample['horizon_seconds'],'PENDING'))
        self.db.commit()
        return len(due)
