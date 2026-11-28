-- Bazaar Compute plugin VM template bootstrap.
-- Runs once inside moelua.NewTemplate to configure the sandbox and GC mode
-- inherited by every cloned plugin State.

-- Disable dynamic code compilation from runtime strings (analogous to CSP / no-eval).
load = nil

-- Switch resident plugin States to Lua 5.5 generational GC for low-latency minor sweeps.
collectgarbage("generational")
