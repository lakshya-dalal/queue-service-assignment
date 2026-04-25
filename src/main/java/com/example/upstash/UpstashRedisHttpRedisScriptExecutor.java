package com.example.upstash;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Upstash REST implementation of {@link RedisScriptExecutor}. */
public final class UpstashRedisHttpRedisScriptExecutor implements RedisScriptExecutor {
  private final HttpClient httpClient;
  private final URI endpoint;
  private final String token;
  private final Duration timeout;

  public UpstashRedisHttpRedisScriptExecutor(String restUrl, String token, Duration timeout) {
    this(HttpClient.newHttpClient(), restUrl, token, timeout);
  }

  public UpstashRedisHttpRedisScriptExecutor(
      HttpClient httpClient, String restUrl, String token, Duration timeout) {
    if (isBlank(restUrl)) {
      throw new IllegalArgumentException("restUrl must not be blank");
    }
    if (isBlank(token)) {
      throw new IllegalArgumentException("token must not be blank");
    }
    this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
    this.endpoint = URI.create(trimTrailingSlash(restUrl));
    this.token = token;
    this.timeout = timeout == null ? Duration.ofSeconds(5) : timeout;
  }

  @Override
  public Object eval(String script, List<String> keys, List<String> args) {
    List<Object> command = new ArrayList<>();
    command.add("EVAL");
    command.add(script);
    command.add(keys.size());
    command.addAll(keys);
    command.addAll(args);

    HttpRequest request =
        HttpRequest.newBuilder(endpoint)
            .timeout(timeout)
            .header("Authorization", "Bearer " + token)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(UpstashRedisJson.writeArray(command)))
            .build();

    try {
      HttpResponse<String> response =
          httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      if (response.statusCode() < 200 || response.statusCode() >= 300) {
        throw new IllegalStateException(
            "Upstash Redis request failed with HTTP "
                + response.statusCode()
                + ": "
                + response.body());
      }
      return UpstashRedisJson.parseUpstashResult(response.body());
    } catch (IOException e) {
      throw new IllegalStateException("Upstash Redis request failed", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Upstash Redis request interrupted", e);
    }
  }

  private static String trimTrailingSlash(String value) {
    String trimmed = value.trim();
    while (trimmed.endsWith("/")) trimmed = trimmed.substring(0, trimmed.length() - 1);
    return trimmed;
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}
