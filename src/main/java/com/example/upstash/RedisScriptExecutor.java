package com.example.upstash;

import java.util.List;

/** Minimal abstraction to keep Redis script execution mockable in tests. */
public interface RedisScriptExecutor {
  Object eval(String script, List<String> keys, List<String> args);
}
