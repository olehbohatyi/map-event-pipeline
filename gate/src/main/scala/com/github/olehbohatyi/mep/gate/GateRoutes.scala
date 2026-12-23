package com.github.olehbohatyi.mep.gate

import zio.*
import zio.http.*
import zio.http.codec.PathCodec
import zio.http.endpoint.openapi.SwaggerUI
import zio.json.*
import zio.stream.ZStream
import zio.telemetry.opentelemetry.common.{ Attribute, Attributes }
import zio.telemetry.opentelemetry.context.IncomingContextCarrier
import zio.telemetry.opentelemetry.tracing.Tracing
import zio.telemetry.opentelemetry.tracing.propagation.TraceContextPropagator

import io.opentelemetry.api.trace.{ SpanKind, StatusCode }
import scala.collection.mutable
import io.github.iltotore.iron.refineEither
import com.github.olehbohatyi.mep.caches.RateLimiter
import com.github.olehbohatyi.mep.domain.{ GeoPoint, Latitude, Longitude, MapEvent }

object GateRoutes:

  // POST /api/v1/events        — ingest a road event (optional Idempotency-Key header); needs an API key
  // POST /api/v1/events/{id}/resolve — ask the pipe to close a stored, open event; needs an API key
  // GET  /api/v1/events/nearby — events around lat/lon within radius (km)
  // GET  /api/v1/events/recent — the latest events, newest first
  // GET  /api/v1/events/live   — server-sent events as the pipe finishes them, optionally within ?bbox=
  // GET  /api/v1/stats         — aggregated counts, optionally ?region=
  // GET  /api/v1/stats/hourly  — hourly counts from the streaming job, optionally ?region= and ?hours=
  // GET  /api/v1/health        — liveness probe
  // GET  /docs/openapi         — Swagger UI over the generated OpenAPI document (assets come from unpkg.com)
  // GET  /map                  — live map page (Leaflet and OpenStreetMap tiles load from the internet)

  private val MaxRadiusKm          = 100.0
  private val MaxLimit             = 500
  private val DefaultRecent        = 200
  private val Heartbeat            = 15.seconds
  // How far ahead of the gate's clock a client's occurredAt may be (clock drift), before it is rejected
  private val MaxClockSkew         = 5.minutes
  private val DefaultHours         = 24
  private val MaxHours             = 168
  // How long an event submission waits for the rate limiter before it is let through as if Redis had failed
  private[gate] val LimiterTimeout = 250.millis

  def apply(
      ingestion: IngestionService,
      resolution: ResolutionService,
      query: QueryService,
      feed: LiveFeed,
      keys: ApiKeys,
      limiter: RateLimiter,
      tracing: Tracing,
    ): Routes[Any, Nothing] =
    val known =
      api(ingestion, resolution, query, feed, keys, limiter) ++
        SwaggerUI.routes(PathCodec.path("docs") / "openapi", GateApi.openApi).handleError(identity) ++
        Routes(Method.GET / "map" -> mapPage)
    Routes.fromIterable(known.routes.map(route => observed(tracing, route.routePattern.pathCodec.render)(route))) ++
      // Unknown paths answer 404 from a real route, so they are traced and counted too: zio-http's server merges the
      // app into its own (`++` keeps the left side's not-found handler), so a wrapped not-found handler is lost
      Routes(observed(tracing, "unmatched")(Method.ANY / trailing -> Handler.notFound))

  /** A server span per request, named by `routeLabel` (the concrete path is the `url.path` attribute), that continues
    * the caller's `traceparent` (the producer span and the pipe's spans then join the same trace), plus request count
    * and latency labelled `routeLabel`. For the live stream both cover the response head only.
    */
  private def observed(tracing: Tracing, routeLabel: String)(route: Route[Any, Nothing]): Route[Any, Nothing] =
    route.transform { handle =>
      // The request's own scope, which zio-http opens per request and closes after the response (body included)
      Handler.scoped[Any](Handler.fromFunctionZIO[Request] { req =>
        val path    = req.path.encode
        val headers =
          mutable.Map.from(req.headers.toList.map(h => h.headerName.toString.toLowerCase -> h.renderedValue))
        tracing.extractSpan(
          TraceContextPropagator.default,
          IncomingContextCarrier.default(headers),
          s"${req.method} $routeLabel",
          SpanKind.SERVER,
          Attributes(
            Attribute.string("http.request.method", req.method.toString),
            Attribute.string("url.path", path),
            Attribute.string("http.route", routeLabel),
          ),
        ) {
          handle(req).merge.timed.flatMap { (took, res) =>
            tracing.setAttribute("http.response.status_code", res.status.code.toLong) *>
              tracing.getCurrentSpanUnsafe.map(_.setStatus(StatusCode.ERROR)).when(res.status.isServerError) *>
              GateMetrics.request(req.method.toString, routeLabel, res.status.code, took).as(res)
          }
        }
      })
    }

  // Served from the jar, whose entries carry a fixed timestamp (and the ETag only that and the size), so browsers would
  // treat the page as fresh for years and keep an old version after a deploy. It is small: never cache it.
  private val mapPage: Handler[Any, Nothing, Request, Response] =
    Handler.fromResource("map/index.html").orDie.map(_.addHeader(Header.CacheControl.NoStore))

  // The API routes alone, without the docs and the map page
  def api(
      ingestion: IngestionService,
      resolution: ResolutionService,
      query: QueryService,
      feed: LiveFeed,
      keys: ApiKeys,
      limiter: RateLimiter,
    ): Routes[Any, Nothing] =
    Routes(
      GateApi.health.implement(_ => ZIO.succeed("OK")),
      guarded(keys, limiter)(GateApi.ingest.implement((key, req) => postEvent(ingestion, req, key))),
      guarded(keys, limiter)(GateApi.resolve.implement(id => resolveEvent(resolution, id))),
      GateApi.nearby.implement((lat, lon, radius, limit) => getNearby(query, lat, lon, radius, limit)),
      GateApi.event.implement(id => getEvent(query, id)),
      GateApi.recent.implement(limit => getRecent(query, limit)),
      GateApi.live.implement(bbox => liveEvents(feed, bbox)),
      GateApi.stats.implement(region => getStats(query, region)),
      GateApi.hourly.implement((region, hours) => getHourly(query, region, hours)),
    ).transform(_.contramap[Request](readBodyAsJson))

  /** Writes (event submissions and resolve requests) need an API key, checked before anything else: a refused request
    * costs no Redis call and no body read. They are then rate limited per client, one counter for both kinds: per key,
    * or per connection address when keys are not required and none was sent (behind a proxy every such client shares
    * the proxy's address, so the limit then belongs in the proxy). If Redis fails, the request goes through (and is
    * counted as `unavailable`): a missing limit is better than a gate that accepts nothing. So does a Redis that does
    * not answer within `LimiterTimeout`; without it a hanging Redis would hang every submission.
    */
  private def guarded(keys: ApiKeys, limiter: RateLimiter)(route: Route[Any, Nothing]): Route[Any, Nothing] =
    route.transform { handle =>
      Handler.scoped[Any](Handler.fromFunctionZIO[Request] { req =>
        keys.check(req.rawHeader(Header.Authorization.name)) match
          case Left(reason)  => GateMetrics.auth("denied").as(unauthorized(reason))
          case Right(client) =>
            GateMetrics.auth(if client.isDefined then "granted" else "open") *>
              limit(limiter, client.fold(s"ip:${req.remoteAddress.fold("unknown")(_.getHostAddress)}")(n => s"key:$n"))
                .flatMap {
                  case RateLimiter.Decision.Allowed             => GateMetrics.rateLimit("allowed") *> handle(req)
                  case RateLimiter.Decision.Limited(retryAfter) =>
                    GateMetrics.rateLimit("limited").as(tooManyRequests(retryAfter))
                }
      })
    }

  private def limit(limiter: RateLimiter, client: String): UIO[RateLimiter.Decision] =
    limiter
      .acquire(client)
      .timeoutFail(RuntimeException(s"no answer within $LimiterTimeout"))(LimiterTimeout)
      .foldCauseZIO(
        cause =>
          ZIO.logWarningCause("rate limiter unavailable; request let through", cause) *>
            GateMetrics.rateLimit("unavailable").as(RateLimiter.Decision.Allowed),
        ZIO.succeed(_),
      )

  private def unauthorized(reason: String): Response =
    Response
      .json(ApiError.Unauthorized(reason).toJson)
      .status(Status.Unauthorized)
      .addHeader(Header.WWWAuthenticate.Bearer(realm = "map-event-pipeline"))

  private def tooManyRequests(retryAfter: Duration): Response =
    Response
      .json(ApiError.TooManyRequests("rate limit exceeded; retry later").toJson)
      .status(Status.TooManyRequests)
      .addHeader(Header.RetryAfter.ByDuration(retryAfter))

  // Bodies are JSON whatever Content-Type the client sends (`curl -d` says form-urlencoded), as before the Endpoint API;
  // zio-http picks the body decoder by that media type, so set it before decoding
  private def readBodyAsJson(req: Request): Request =
    req.copy(body = req.body.contentType(MediaType.application.json))

  private def internal(op: String)(err: Throwable): UIO[ApiError.Internal] =
    ZIO.logErrorCause(s"$op failed", Cause.fail(err)).as(ApiError.Internal("internal"))

  private def postEvent(
      ingestion: IngestionService,
      req: EventRequest,
      idempotencyKey: Option[String],
    ): IO[ApiError, Either[IngestDuplicate, IngestAccepted]] =
    notInTheFuture(req) *>
      ingestion
        .ingest(req, idempotencyKey.map(_.trim).filter(_.nonEmpty))
        .tapError(err => internal("ingest")(err).unit)
        .mapError(_ => ApiError.Internal("internal"))
        .tap {
          case IngestionResult.Accepted(_)   => GateMetrics.ingest(req, "accepted")
          case IngestionResult.Duplicate(_)  => GateMetrics.ingest(req, "duplicate")
          case IngestionResult.InProgress(_) => GateMetrics.ingest(req, "in_progress")
        }
        .flatMap {
          case IngestionResult.Accepted(id)  => ZIO.succeed(Right(IngestAccepted(id, "accepted")))
          case IngestionResult.Duplicate(id) => ZIO.succeed(Left(IngestDuplicate(id, "duplicate")))
          case IngestionResult.InProgress(_) =>
            ZIO.fail(ApiError.Conflict("a request with this Idempotency-Key is still being processed; retry it"))
        }

  private def resolveEvent(resolution: ResolutionService, id: java.util.UUID): IO[ApiError, ResolveAccepted] =
    resolution.resolve(id).catchAll(internalFail("resolve")).flatMap {
      case ResolveResult.Requested(_)             => ZIO.succeed(ResolveAccepted(id, "resolving"))
      case ResolveResult.NotFound(_)              => ZIO.fail(ApiError.NotFound(s"no stored event $id"))
      case ResolveResult.AlreadyClosed(_, status) => ZIO.fail(ApiError.Conflict(s"event $id is already $status"))
    }

  // occurredAt is client input. A far-future one would sort first in /recent for good and never age off the map
  private def notInTheFuture(req: EventRequest): IO[ApiError.BadRequest, Unit] =
    Clock.instant.flatMap { now =>
      ZIO
        .fail(ApiError.BadRequest(s"occurredAt must not be more than ${MaxClockSkew.toMinutes} minutes in the future"))
        .when(req.occurredAt.exists(_.isAfter(now.plus(MaxClockSkew))))
        .unit
    }

  private def getNearby(
      query: QueryService,
      lat: Double,
      lon: Double,
      radius: Option[Double],
      limit: Option[Int],
    ): IO[ApiError, NearbyResponse] =
    val r       = radius.getOrElse(5.0)
    val l       = limit.getOrElse(50)
    val invalid =
      if !(r > 0 && r <= MaxRadiusKm) then Some(s"radius must be within (0, $MaxRadiusKm]")
      else if l <= 0 || l > MaxLimit then Some(s"limit must be within [1, $MaxLimit]")
      else None
    for
      latitude  <- ZIO.fromEither(lat.refineEither: Either[String, Latitude]).mapError(ApiError.BadRequest(_))
      longitude <- ZIO.fromEither(lon.refineEither: Either[String, Longitude]).mapError(ApiError.BadRequest(_))
      _         <- ZIO.foreachDiscard(invalid)(msg => ZIO.fail(ApiError.BadRequest(msg)))
      found     <- query.findNearby(GeoPoint(latitude, longitude), r, l).catchAll(internalFail("nearby query"))
    yield found

  private def getEvent(query: QueryService, id: java.util.UUID): IO[ApiError, MapEvent] =
    query
      .find(id)
      .catchAll(internalFail("event query"))
      .someOrFail(ApiError.NotFound(s"no stored event $id"))

  private def getRecent(query: QueryService, limit: Option[Int]): IO[ApiError, RecentResponse] =
    val l = limit.getOrElse(DefaultRecent)
    if l <= 0 || l > MaxLimit then ZIO.fail(ApiError.BadRequest(s"limit must be within [1, $MaxLimit]"))
    else query.recent(l).catchAll(internalFail("recent query"))

  // The payload is the same zio-json MapEvent as everywhere else (absent fields omitted), and the id lets clients
  // drop the occasional duplicate. Heartbeats keep proxies from closing an idle connection.
  private def liveEvents(
      feed: LiveFeed,
      bbox: Option[String],
    ): IO[ApiError.BadRequest, ZStream[Any, Nothing, ServerSentEvent[String]]] =
    ZIO
      .fromEither(bbox.filter(_.nonEmpty).map(BoundingBox.parse).fold(Right(None))(_.map(Some(_))))
      .mapError(ApiError.BadRequest(_))
      .map { area =>
        feed
          .subscribe(area)
          .map(sse)
          .merge(ZStream.tick(Heartbeat).as(ServerSentEvent.heartbeat), ZStream.HaltStrategy.Left)
      }

  private def sse(event: MapEvent): ServerSentEvent[String] =
    ServerSentEvent(event.toJson, eventType = Some("event"), id = Some(event.id.toString))

  private def getStats(query: QueryService, region: Option[String]): IO[ApiError.Internal, StatsResponse] =
    val filter = region.filter(_.nonEmpty)
    query.stats(filter).map(StatsResponse(filter, _)).catchAll(internalFail("stats query"))

  private def getHourly(query: QueryService, region: Option[String], hours: Option[Int]): IO[ApiError, HourlyResponse] =
    val filter = region.filter(_.nonEmpty)
    val h      = hours.getOrElse(DefaultHours)
    if h <= 0 || h > MaxHours then ZIO.fail(ApiError.BadRequest(s"hours must be within [1, $MaxHours]"))
    else query.hourly(filter, h).map(HourlyResponse(filter, h, _)).catchAll(internalFail("hourly query"))

  private def internalFail(op: String)(err: Throwable): IO[ApiError.Internal, Nothing] =
    internal(op)(err).flatMap(ZIO.fail(_))
