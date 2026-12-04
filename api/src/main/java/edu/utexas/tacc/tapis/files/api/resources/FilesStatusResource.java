package edu.utexas.tacc.tapis.files.api.resources;

import javax.inject.Inject;
import javax.validation.constraints.Max;
import javax.validation.constraints.Min;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.ForbiddenException;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.SecurityContext;

import edu.utexas.tacc.tapis.files.api.FilesApplication;
import edu.utexas.tacc.tapis.files.api.utils.ApiUtils;
import edu.utexas.tacc.tapis.files.lib.exceptions.ServiceException;
import edu.utexas.tacc.tapis.files.lib.services.FilePermsService;
import edu.utexas.tacc.tapis.files.lib.services.FilesStatusService;
import edu.utexas.tacc.tapis.shared.TapisConstants;
import edu.utexas.tacc.tapis.shared.threadlocal.TapisThreadContext;
import edu.utexas.tacc.tapis.shared.threadlocal.TapisThreadLocal;
import edu.utexas.tacc.tapis.sharedapi.responses.TapisResponse;
import edu.utexas.tacc.tapis.sharedapi.security.AuthenticatedUser;
import edu.utexas.tacc.tapis.sharedapi.security.ResourceRequestUser;
import edu.utexas.tacc.tapis.sharedapi.utils.TapisRestUtils;
import org.glassfish.grizzly.http.server.Request;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;

/*
 * JAX-RS REST resource for reporting Tapis Files transfer and SSH session status to site admins.
 * jax-rs annotations map HTTP verb + endpoint to method invocation and map query parameters.
 *
 * Endpoints (all under /v3/files/admin/status, all require a SITE_ADMIN role):
 *   GET /summary                 - task counts for top, parent and child tasks
 *   GET /tasks/top               - top tasks in progress, recent successes and recent errors
 *   GET /tasks/parent            - parent tasks queued, awaiting retry, assigned to workers and in progress
 *   GET /tasks/child             - child tasks queued, awaiting retry, assigned to workers and in progress
 *   GET /tasks/{topTaskIdOrUuid} - one top task with its parent and child tasks
 *   GET /sessions                - latest SSH session pool statistics for each Files process
 */
@Path("/v3/files/admin/status")
public class FilesStatusResource
{
  private static final Logger log = LoggerFactory.getLogger(FilesStatusResource.class);
  private final String className = getClass().getSimpleName();

  // Operation names, used in log and response messages
  private static final String OP_STATUS_SUMMARY = "statusSummary";
  private static final String OP_TOP_TASK_STATS = "topTaskStats";
  private static final String OP_PARENT_TASK_STATS = "parentTaskStats";
  private static final String OP_CHILD_TASK_STATS = "childTaskStats";
  private static final String OP_TASK_DETAILS = "taskDetails";
  private static final String OP_SESSION_STATS = "sessionStats";

  // ************************************************************************
  // *********************** Fields *****************************************
  // ************************************************************************
  @Context
  private Request _request;

  @Inject
  private FilesStatusService statusService;

  @Inject
  private FilePermsService filePermsService;

  // ************************************************************************
  // *********************** Public Methods *********************************
  // ************************************************************************
  @GET
  @Path("/summary")
  @Produces(MediaType.APPLICATION_JSON)
  public Response getSummaryStatus(@Context SecurityContext securityContext)
  {
    ResourceRequestUser rUser = checkAdminRequest(securityContext, OP_STATUS_SUMMARY);
    return respond(rUser, OP_STATUS_SUMMARY, statusService::getStatusSummary);
  }

  @GET
  @Path("/tasks/top")
  @Produces(MediaType.APPLICATION_JSON)
  public Response getTopTaskDetails(@QueryParam("limit") @DefaultValue("1000") @Min(1) @Max(100000) int limit,
                                    @QueryParam("successLimit") @DefaultValue("100") @Min(1) @Max(100000) int successLimit,
                                    @QueryParam("errorLimit") @DefaultValue("100") @Min(1) @Max(100000) int errorLimit,
                                    @Context SecurityContext securityContext)
  {
    ResourceRequestUser rUser = checkAdminRequest(securityContext, OP_TOP_TASK_STATS);
    return respond(rUser, OP_TOP_TASK_STATS, () -> statusService.getTopTaskDetails(limit, successLimit, errorLimit));
  }

  @GET
  @Path("/tasks/parent")
  @Produces(MediaType.APPLICATION_JSON)
  public Response getParentTaskDetails(@QueryParam("limitPerType") @DefaultValue("1000") @Min(1) @Max(100000) int limitPerType,
                                       @Context SecurityContext securityContext)
  {
    ResourceRequestUser rUser = checkAdminRequest(securityContext, OP_PARENT_TASK_STATS);
    return respond(rUser, OP_PARENT_TASK_STATS, () -> statusService.getParentTaskDetails(limitPerType));
  }

  @GET
  @Path("/tasks/child")
  @Produces(MediaType.APPLICATION_JSON)
  public Response getChildTaskDetails(@QueryParam("limitPerType") @DefaultValue("1000") @Min(1) @Max(100000) int limitPerType,
                                      @Context SecurityContext securityContext)
  {
    ResourceRequestUser rUser = checkAdminRequest(securityContext, OP_CHILD_TASK_STATS);
    return respond(rUser, OP_CHILD_TASK_STATS, () -> statusService.getChildTaskDetails(limitPerType));
  }

  @GET
  @Path("/tasks/{topTaskIdOrUuid}")
  @Produces(MediaType.APPLICATION_JSON)
  public Response getTaskDetails(@PathParam("topTaskIdOrUuid") String topTaskIdOrUuid,
                                 @QueryParam("parentLimit") @DefaultValue("100") @Min(1) @Max(100000) int parentLimit,
                                 @QueryParam("childLimit") @DefaultValue("100") @Min(1) @Max(100000) int childLimit,
                                 @Context SecurityContext securityContext)
  {
    ResourceRequestUser rUser = checkAdminRequest(securityContext, OP_TASK_DETAILS);

    // Parse the path parameter first (UUID, otherwise integer id) so that a bad value is a 400, and so
    // that exceptions from the service call are never mistaken for parse failures.
    UUID parsedUuid = null;
    Integer parsedId = null;
    try {
      parsedUuid = UUID.fromString(topTaskIdOrUuid);
    } catch (IllegalArgumentException e) {
      try {
        parsedId = Integer.valueOf(topTaskIdOrUuid);
      } catch (NumberFormatException nfe) {
        String msg = ApiUtils.getMsgAuth("FAPI_STATUS_INVALID_TASK_ID", rUser, OP_TASK_DETAILS, topTaskIdOrUuid);
        log.warn(msg);
        throw new BadRequestException(msg);
      }
    }

    final UUID taskUuid = parsedUuid;
    final Integer taskId = parsedId;
    return respond(rUser, OP_TASK_DETAILS, () -> (taskUuid != null)
            ? statusService.getTaskDetailsByUuid(taskUuid, parentLimit, childLimit)
            : statusService.getTaskDetailsByTaskId(taskId, parentLimit, childLimit));
  }

  @GET
  @Path("/sessions")
  @Produces(MediaType.APPLICATION_JSON)
  public Response sessionStats(@Context SecurityContext securityContext)
  {
    ResourceRequestUser rUser = checkAdminRequest(securityContext, OP_SESSION_STATS);
    return respond(rUser, OP_SESSION_STATS, statusService::getConnectionInfo);
  }

  // ************************************************************************
  // *********************** Private Methods ********************************
  // ************************************************************************

  /** A status service call that may fail with a ServiceException. */
  @FunctionalInterface
  private interface StatusCall<T>
  {
    T get() throws ServiceException;
  }

  /**
   * Runs a status service call and wraps the result in a success response. A ServiceException is
   * logged and returned as a 500. Other exceptions (e.g. NotFoundException) propagate to the
   * exception mapper unchanged.
   */
  private <T> Response respond(ResourceRequestUser rUser, String opName, StatusCall<T> call)
  {
    T result;
    try {
      result = call.get();
    } catch (ServiceException e) {
      String msg = ApiUtils.getMsgAuth("FAPI_OP_ERROR", rUser, opName, e.getMessage());
      log.error(msg, e);
      throw new WebApplicationException(msg, e);
    }

    String msg = ApiUtils.getMsgAuth("FAPI_STATUS_OP_COMPLETE", rUser, opName);
    return Response.ok(TapisResponse.createSuccessResponse(msg, result)).build();
  }

  /**
   * Common request validation shared by all status endpoints: context check, trace logging,
   * and service-restriction check.
   * Throws WebApplicationException if the thread context is invalid.
   * @return the ResourceRequestUser for the caller
   */
  private ResourceRequestUser checkRequest(SecurityContext securityContext, String opName)
  {
    TapisThreadContext threadContext = TapisThreadLocal.tapisThreadContext.get(); // Local thread context
    Response resp1 = ApiUtils.checkContext(threadContext);
    if (resp1 != null) throw new WebApplicationException(resp1);

    ResourceRequestUser rUser = new ResourceRequestUser((AuthenticatedUser) securityContext.getUserPrincipal());
    if (log.isTraceEnabled()) {
      ApiUtils.logRequest(rUser, className, opName, _request.getRequestURL().toString());
    }

    TapisRestUtils.checkServiceRestrictions(TapisConstants.SERVICE_NAME_FILES, FilesApplication.getTrustedServices(), rUser);
    return rUser;
  }

  /**
   * Same as checkRequest(), but additionally requires that the caller be a tenant admin. Used by
   * endpoints (such as getParentWorkerStatus) that report cross-tenant/cross-user information.
   * Throws WebApplicationException (via checkContext) or ForbiddenException on failure.
   * @return the ResourceRequestUser for the caller, once all checks have passed.
   */
  private ResourceRequestUser checkAdminRequest(SecurityContext securityContext, String opName)
  {
    // TODO:  Check for permission site-super-user or files-site-admin in a SITE_ADMIN role using new sk api changes.
    ResourceRequestUser rUser = checkRequest(securityContext, opName);

    boolean isPermitted;
    try {
      isPermitted = filePermsService.isSiteAdmin(rUser.getOboTenantId(), rUser.getOboUserId());
    } catch (ServiceException e) {
      // Fail closed - if we can't determine admin status, treat the caller as not authorized.
      String msg = ApiUtils.getMsgAuth("FAPI_STATUS_PERMISSION_REQUIRED", rUser, opName);
      log.error(msg, e);
      throw new ForbiddenException(msg);
    }

    if (!isPermitted) {
      String msg = ApiUtils.getMsgAuth("FAPI_STATUS_PERMISSION_REQUIRED", rUser, opName);
      log.warn(msg);
      throw new ForbiddenException(msg);
    }
    return rUser;
  }

}
