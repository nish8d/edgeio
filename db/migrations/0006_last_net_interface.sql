-- Byte counters belong to one interface. Remember which one the previous counters came from, so
-- a device that switches (e.g. Wi-Fi to Ethernet) doesn't get a rate from unrelated counters.
ALTER TABLE devices ADD COLUMN last_net_interface text;

UPDATE devices d SET last_net_interface = r.net_interface
FROM health_readings r
WHERE r.device_id = d.device_id AND r.ts = d.last_seen;
