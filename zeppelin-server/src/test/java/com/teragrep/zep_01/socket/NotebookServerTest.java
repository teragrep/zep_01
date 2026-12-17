/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.teragrep.zep_01.socket;

import static java.util.Arrays.asList;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

import javax.servlet.http.HttpServletRequest;

import com.teragrep.zep_01.interpreter.*;
import com.teragrep.zep_01.notebook.repo.Revision;
import com.teragrep.zep_01.socket.fakes.FilteringFakeNotebookSocket;
import com.teragrep.zep_01.ticket.TicketContainer;
import jakarta.json.Json;
import org.apache.thrift.TException;
import com.teragrep.zep_01.conf.ZeppelinConfiguration;
import com.teragrep.zep_01.display.AngularObject;
import com.teragrep.zep_01.display.AngularObjectBuilder;
import com.teragrep.zep_01.interpreter.remote.RemoteAngularObjectRegistry;
import com.teragrep.zep_01.interpreter.thrift.ParagraphInfo;
import com.teragrep.zep_01.notebook.AuthorizationService;
import com.teragrep.zep_01.notebook.Note;
import com.teragrep.zep_01.notebook.Notebook;
import com.teragrep.zep_01.notebook.Paragraph;
import com.teragrep.zep_01.common.Message;
import com.teragrep.zep_01.common.Message.OP;
import com.teragrep.zep_01.rest.AbstractTestRestApi;
import com.teragrep.zep_01.scheduler.Job;
import com.teragrep.zep_01.service.NotebookService;
import com.teragrep.zep_01.service.ServiceContext;
import com.teragrep.zep_01.user.AuthenticationInfo;
import com.teragrep.zep_01.utils.TestUtils;
import org.junit.*;
import org.junit.jupiter.api.Assertions;
import org.mockito.Mockito;


/** Basic REST API tests for notebookServer. */
public class NotebookServerTest extends AbstractTestRestApi {
  private static Notebook notebook;
  private static NotebookServer notebookServer;
  private static NotebookService notebookService;
  private static AuthorizationService authorizationService;
  private HttpServletRequest mockRequest;
  private AuthenticationInfo anonymous;

  @BeforeClass
  public static void init() throws Exception {
    AbstractTestRestApi.startUp(NotebookServerTest.class.getSimpleName());
    notebook = TestUtils.getInstance(Notebook.class);
    authorizationService =  TestUtils.getInstance(AuthorizationService.class);
    notebookServer = TestUtils.getInstance(NotebookServer.class);
    notebookService = TestUtils.getInstance(NotebookService.class);
  }

  @AfterClass
  public static void destroy() throws Exception {
    AbstractTestRestApi.shutDown();
  }

  @After
  public void cleanupNotebooks() throws IOException {
    for(Note note : notebook.getAllNotes()){
      notebook.removeNote(note,AuthenticationInfo.ANONYMOUS);
    }
    // must clean up notebookServer's Notebook field, since some tests call notebookServer.setNotebook() with a Mock, and that affects any tests that get executed after them, causing failures.
    notebookServer.setNotebook(()->notebook);
  }

  @Before
  public void setUp() {
    mockRequest = mock(HttpServletRequest.class);
    anonymous = AuthenticationInfo.ANONYMOUS;
  }

  @Test
  public void checkOrigin() throws UnknownHostException {
    String origin = "http://" + InetAddress.getLocalHost().getHostName() + ":8080";
    assertTrue("Origin " + origin + " is not allowed. Please check your hostname.",
          notebookServer.checkOrigin(mockRequest, origin));
  }

  @Test
  public void checkInvalidOrigin(){
    assertFalse(notebookServer.checkOrigin(mockRequest, "http://evillocalhost:8080"));
  }

  @Test
  public void testCollaborativeEditing() throws IOException {
    if (!ZeppelinConfiguration.create().isZeppelinNotebookCollaborativeModeEnable()) {
      return;
    }
    WebSocketEndpoint sock1 = createWebSocket();
    WebSocketEndpoint sock2 = createWebSocket();

    String noteName = "Note with millis " + System.currentTimeMillis();
    notebookServer.onMessage(sock1, new Message(OP.NEW_NOTE).put("name", noteName).toJson());
    Note createdNote = null;
    for (Note note : notebook.getAllNotes()) {
      if (note.getName().equals(noteName)) {
        createdNote = note;
        break;
      }
    }

    Message message = new Message(OP.GET_NOTE).put("id", createdNote.getId());
    notebookServer.onMessage(sock1, message.toJson());
    notebookServer.onMessage(sock2, message.toJson());

    Paragraph paragraph = createdNote.getParagraphs().get(0);
    String paragraphId = paragraph.getId();

    String[] patches = new String[]{
        "@@ -0,0 +1,3 @@\n+ABC\n",            // ABC
        "@@ -1,3 +1,4 @@\n ABC\n+%0A\n",      // press Enter
        "@@ -1,4 +1,7 @@\n ABC%0A\n+abc\n",   // abc
        "@@ -1,7 +1,45 @@\n ABC\n-%0Aabc\n+ ssss%0Aabc ssss\n" // add text in two string
    };

    // previously the mocks were reset() here to start the message count from 0 for future assertions, but that also clears the .thenReturn() rules set by createWebSocket(), leading to an NPE.
    int sock1SendCount = (int) Mockito.mockingDetails(sock1)
            .getInvocations()
            .stream()
            .filter(inv -> inv.getMethod().getName().equals("send"))
            .count();
    int sock2SendCount = (int) Mockito.mockingDetails(sock2)
            .getInvocations()
            .stream()
            .filter(inv -> inv.getMethod().getName().equals("send"))
            .count();

    patchParagraph(sock1, paragraphId, patches[0]);
    assertEquals("ABC", paragraph.getText());
    verify(sock1, times(sock1SendCount)).send(anyString());
    verify(sock2, times(++sock2SendCount)).send(anyString());

    patchParagraph(sock2, paragraphId, patches[1]);
    assertEquals("ABC\n", paragraph.getText());
    verify(sock1, times(++sock1SendCount)).send(anyString());
    verify(sock2, times(sock2SendCount)).send(anyString());

    patchParagraph(sock1, paragraphId, patches[2]);
    assertEquals("ABC\nabc", paragraph.getText());
    verify(sock1, times(sock1SendCount)).send(anyString());
    verify(sock2, times(++sock2SendCount)).send(anyString());

    patchParagraph(sock2, paragraphId, patches[3]);
    assertEquals("ABC ssss\nabc ssss", paragraph.getText());
    verify(sock1, times(++sock1SendCount)).send(anyString());
    verify(sock2, times(sock2SendCount)).send(anyString());
  }

  private void patchParagraph(WebSocketEndpoint noteSocket, String paragraphId, String patch) {
    Message message = new Message(OP.PATCH_PARAGRAPH);
    message.put("patch", patch);
    message.put("id", paragraphId);
    notebookServer.onMessage(noteSocket, message.toJson());
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testMakeSureNoAngularObjectBroadcastToWebsocketWhoFireTheEvent()
          throws IOException, InterruptedException {
    Note note1 = notebook.createNote("note1", anonymous);

    // get reference to interpreterGroup
    InterpreterGroup interpreterGroup = null;
    List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
    for (InterpreterSetting setting : settings) {
      if (setting.getName().equals("md")) {
        interpreterGroup = setting.getOrCreateInterpreterGroup("anonymous", note1.getId());
        break;
      }
    }

    // start interpreter process
    Paragraph p1 = note1.addNewParagraph(AuthenticationInfo.ANONYMOUS);
    p1.setText("%md start remote interpreter process");
    p1.setAuthenticationInfo(anonymous);
    note1.run(p1.getId());

    // wait for paragraph finished
    while (true) {
      if (p1.getStatus() == Job.Status.FINISHED) {
        break;
      }
      Thread.sleep(100);
    }
    // sleep for 1 second to make sure job running thread finish to fire event. See ZEPPELIN-3277
    Thread.sleep(1000);

    // add angularObject
    interpreterGroup.getAngularObjectRegistry().add("object1", "value1", note1.getId(), null);

    // create two sockets and open it
    WebSocketEndpoint sock1 = createWebSocket();
    WebSocketEndpoint sock2 = createWebSocket();

    assertEquals(sock1, sock1);
    assertNotEquals(sock1, sock2);

    notebookServer.onOpen(sock1);
    notebookServer.onOpen(sock2);
    verify(sock1, times(0)).send(anyString()); // getNote, getAngularObject
    // open the same notebook from sockets
    notebookServer.onMessage(sock1, new Message(OP.GET_NOTE).put("id", note1.getId()).toJson());
    notebookServer.onMessage(sock2, new Message(OP.GET_NOTE).put("id", note1.getId()).toJson());

    reset(sock1);
    reset(sock2);

    // update object from sock1
    notebookServer.onMessage(sock1,
            new Message(OP.ANGULAR_OBJECT_UPDATED)
                    .put("noteId", note1.getId())
                    .put("name", "object1")
                    .put("value", "value1")
                    .put("interpreterGroupId", interpreterGroup.getId()).toJson());


    // expect object is broadcasted except for where the update is created
    verify(sock1, times(0)).send(anyString());
    verify(sock2, times(1)).send(anyString());
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testAngularObjectSaveToNote()
      throws IOException, InterruptedException {
    // create a notebook
    Note note1 = notebook.createNote("note1", "angular", anonymous);

    // get reference to interpreterGroup
    InterpreterGroup interpreterGroup = null;
    List<InterpreterSetting> settings = note1.getBindedInterpreterSettings(new ArrayList<>());
    for (InterpreterSetting setting : settings) {
      if (setting.getName().equals("angular")) {
        interpreterGroup = setting.getOrCreateInterpreterGroup("anonymous", note1.getId());
        break;
      }
    }

    // start interpreter process
    Paragraph p1 = note1.addNewParagraph(AuthenticationInfo.ANONYMOUS);
    p1.setText("%angular <h2>Bind here : {{COMMAND_TYPE}}</h2>");
    p1.setAuthenticationInfo(anonymous);
    note1.run(p1.getId());

    // wait for paragraph finished
    while (true) {
      if (p1.getStatus() == Job.Status.FINISHED) {
        break;
      }
      Thread.sleep(100);
    }
    // sleep for 1 second to make sure job running thread finish to fire event. See ZEPPELIN-3277
    Thread.sleep(1000);

    // create two sockets and open it
    WebSocketEndpoint sock1 = createWebSocket();

    notebookServer.onOpen(sock1);
    verify(sock1, times(0)).send(anyString()); // getNote, getAngularObject
    // open the same notebook from sockets
    notebookServer.onMessage(sock1, new Message(OP.GET_NOTE).put("id", note1.getId()).toJson());

    reset(sock1);

    // bind object from sock1
    notebookServer.onMessage(sock1,
            new Message(OP.ANGULAR_OBJECT_CLIENT_BIND)
                    .put("noteId", note1.getId())
                    .put("paragraphId", p1.getId())
                    .put("name", "COMMAND_TYPE")
                    .put("value", "COMMAND_TYPE_VALUE")
                    .put("interpreterGroupId", interpreterGroup.getId()).toJson());
    List<AngularObject> list = note1.getAngularObjects("angular-shared_process");
    assertEquals(1, list.size());
    assertEquals(list.get(0).getNoteId(), note1.getId());
    assertEquals(list.get(0).getParagraphId(), p1.getId());
    assertEquals("COMMAND_TYPE", list.get(0).getName());
    assertEquals("COMMAND_TYPE_VALUE", list.get(0).get());
    // Check if the interpreterGroup AngularObjectRegistry is updated
    Map<String, Map<String, AngularObject>> mapRegistry = interpreterGroup.getAngularObjectRegistry().getRegistry();
    AngularObject ao = mapRegistry.get(note1.getId() + "_" + p1.getId()).get("COMMAND_TYPE");
    assertEquals("COMMAND_TYPE", ao.getName());
    assertEquals("COMMAND_TYPE_VALUE", ao.get());

    // update bind object from sock1
    notebookServer.onMessage(sock1,
            new Message(OP.ANGULAR_OBJECT_UPDATED)
                    .put("noteId", note1.getId())
                    .put("paragraphId", p1.getId())
                    .put("name", "COMMAND_TYPE")
                    .put("value", "COMMAND_TYPE_VALUE_UPDATE")
                    .put("interpreterGroupId", interpreterGroup.getId()).toJson());
    list = note1.getAngularObjects("angular-shared_process");
    assertEquals(1, list.size());
    assertEquals(list.get(0).getNoteId(), note1.getId());
    assertEquals(list.get(0).getParagraphId(), p1.getId());
    assertEquals("COMMAND_TYPE", list.get(0).getName());
    assertEquals("COMMAND_TYPE_VALUE_UPDATE", list.get(0).get());
    // Check if the interpreterGroup AngularObjectRegistry is updated
    mapRegistry = interpreterGroup.getAngularObjectRegistry().getRegistry();
    AngularObject ao1 = mapRegistry.get(note1.getId() + "_" + p1.getId()).get("COMMAND_TYPE");
    assertEquals("COMMAND_TYPE", ao1.getName());
    assertEquals("COMMAND_TYPE_VALUE_UPDATE", ao1.get());

    // unbind object from sock1
    notebookServer.onMessage(sock1,
            new Message(OP.ANGULAR_OBJECT_CLIENT_UNBIND)
                    .put("noteId", note1.getId())
                    .put("paragraphId", p1.getId())
                    .put("name", "COMMAND_TYPE")
                    .put("value", "COMMAND_TYPE_VALUE")
                    .put("interpreterGroupId", interpreterGroup.getId()).toJson());
    list = note1.getAngularObjects("angular-shared_process");
    assertEquals(0, list.size());
    // Check if the interpreterGroup AngularObjectRegistry is delete
    mapRegistry = interpreterGroup.getAngularObjectRegistry().getRegistry();
    AngularObject ao2 = mapRegistry.get(note1.getId() + "_" + p1.getId()).get("COMMAND_TYPE");
    assertNull(ao2);
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testLoadAngularObjectFromNote() throws IOException, InterruptedException {
    // create a notebook
    Note note1 = notebook.createNote("note1", anonymous);

    // get reference to interpreterGroup
    InterpreterGroup interpreterGroup = null;
    List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
    for (InterpreterSetting setting : settings) {
      if (setting.getName().equals("angular")) {
        interpreterGroup = setting.getOrCreateInterpreterGroup("anonymous", note1.getId());
        break;
      }
    }

    // start interpreter process
    Paragraph p1 = note1.addNewParagraph(AuthenticationInfo.ANONYMOUS);
    p1.setText("%angular <h2>Bind here : {{COMMAND_TYPE}}</h2>");
    p1.setAuthenticationInfo(anonymous);
    note1.run(p1.getId());

    // wait for paragraph finished
    while (true) {
      if (p1.getStatus() == Job.Status.FINISHED) {
        break;
      }
      Thread.sleep(100);
    }
    // sleep for 1 second to make sure job running thread finish to fire event. See ZEPPELIN-3277
    Thread.sleep(1000);

    // set note AngularObject
    AngularObject ao = new AngularObject("COMMAND_TYPE", "COMMAND_TYPE_VALUE", note1.getId(), p1.getId(), null);
    note1.addOrUpdateAngularObject("angular-shared_process", ao);

    // create sockets and open it
    WebSocketEndpoint sock1 = createWebSocket();
    notebookServer.onOpen(sock1);

    // Check the AngularObjectRegistry of the interpreterGroup before executing GET_NOTE
    Map<String, Map<String, AngularObject>> mapRegistry1 = interpreterGroup.getAngularObjectRegistry().getRegistry();
    assertEquals(0, mapRegistry1.size());

    // open the notebook from sockets, AngularObjectRegistry that triggers the update of the interpreterGroup
    notebookServer.onMessage(sock1, new Message(OP.GET_NOTE).put("id", note1.getId()).toJson());
    Thread.sleep(1000);

    // After executing GET_NOTE, check the AngularObjectRegistry of the interpreterGroup
    Map<String, Map<String, AngularObject>> mapRegistry2 = interpreterGroup.getAngularObjectRegistry().getRegistry();
    assertEquals(2, mapRegistry1.size());
    AngularObject ao1 = mapRegistry2.get(note1.getId() + "_" + p1.getId()).get("COMMAND_TYPE");
    assertEquals("COMMAND_TYPE", ao1.getName());
    assertEquals("COMMAND_TYPE_VALUE", ao1.get());
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testImportNotebook() throws IOException {
    String msg = "{\"op\":\"IMPORT_NOTE\",\"data\":" +
        "{\"note\":{\"paragraphs\": [{\"text\": \"Test " +
        "paragraphs import\"," + "\"progressUpdateIntervalMs\":500," +
        "\"config\":{},\"settings\":{}}]," +
        "\"name\": \"Test Zeppelin notebook import\",\"config\": " +
        "{}}}}";
    Message messageReceived = notebookServer.deserializeMessage(msg);
    ServiceContext context = new ServiceContext(AuthenticationInfo.ANONYMOUS, new HashSet<>());
    Note note = notebookServer.importNote(null, context, messageReceived);;

    assertNotEquals(null, notebook.getNote(note.getId()));
    assertEquals("Test Zeppelin notebook import", notebook.getNote(note.getId()).getName());
    assertEquals("Test paragraphs import", notebook.getNote(note.getId()).getParagraphs().get(0)
            .getText());
  }

  @Test
  public void bindAngularObjectToRemoteForParagraphs() throws Exception {
    //Given
    final String varName = "name";
    final String value = "DuyHai DOAN";
    final Message messageReceived = new Message(OP.ANGULAR_OBJECT_CLIENT_BIND)
            .put("noteId", "noteId")
            .put("name", varName)
            .put("value", value)
            .put("paragraphId", "paragraphId");

    final Notebook notebook = mock(Notebook.class);
    notebookServer.setNotebook(() -> notebook);
    notebookServer.setNotebookService(() -> notebookService);
    final Note note = mock(Note.class, RETURNS_DEEP_STUBS);

    when(notebook.getNote("noteId")).thenReturn(note);
    final Paragraph paragraph = mock(Paragraph.class, RETURNS_DEEP_STUBS);
    when(note.getParagraph("paragraphId")).thenReturn(paragraph);

    final RemoteAngularObjectRegistry mdRegistry = mock(RemoteAngularObjectRegistry.class);
    final InterpreterGroup mdGroup = new InterpreterGroup("mdGroup");
    mdGroup.setAngularObjectRegistry(mdRegistry);

    when(paragraph.getBindedInterpreter().getInterpreterGroup()).thenReturn(mdGroup);

    final AngularObject<String> ao1 = AngularObjectBuilder.build(varName, value, "noteId",
            "paragraphId");

    when(mdRegistry.addAndNotifyRemoteProcess(varName, value, "noteId", "paragraphId"))
            .thenReturn(ao1);

    WebSocketEndpoint conn = mock(WebSocketEndpoint.class);
    WebSocketEndpoint otherConn = mock(WebSocketEndpoint.class);

    final String mdMsg1 = notebookServer.serializeMessage(new Message(OP.ANGULAR_OBJECT_UPDATE)
            .put("angularObject", ao1)
            .put("interpreterGroupId", "mdGroup")
            .put("noteId", "noteId")
            .put("paragraphId", "paragraphId"));

    notebookServer.getConnectionManager().noteSocketMap.put("noteId", asList(conn, otherConn));

    // When
    notebookServer.angularObjectClientBind(conn, messageReceived);

    // Then
    verify(mdRegistry, never()).addAndNotifyRemoteProcess(varName, value, "noteId", null);

    verify(otherConn).send(mdMsg1);
  }

  @Test
  public void unbindAngularObjectFromRemoteForParagraphs() throws Exception {
    //Given
    final String varName = "name";
    final String value = "val";
    final Message messageReceived = new Message(OP.ANGULAR_OBJECT_CLIENT_UNBIND)
            .put("noteId", "noteId")
            .put("name", varName)
            .put("paragraphId", "paragraphId");

    final Notebook notebook = mock(Notebook.class);
    notebookServer.setNotebook(() -> notebook);
    notebookServer.setNotebookService(() -> notebookService);
    final Note note = mock(Note.class, RETURNS_DEEP_STUBS);
    when(notebook.getNote("noteId")).thenReturn(note);
    final Paragraph paragraph = mock(Paragraph.class, RETURNS_DEEP_STUBS);
    when(note.getParagraph("paragraphId")).thenReturn(paragraph);

    final RemoteAngularObjectRegistry mdRegistry = mock(RemoteAngularObjectRegistry.class);
    final InterpreterGroup mdGroup = new InterpreterGroup("mdGroup");
    mdGroup.setAngularObjectRegistry(mdRegistry);

    when(paragraph.getBindedInterpreter().getInterpreterGroup()).thenReturn(mdGroup);

    final AngularObject<String> ao1 = AngularObjectBuilder.build(varName, value, "noteId",
            "paragraphId");
    when(mdRegistry.removeAndNotifyRemoteProcess(varName, "noteId", "paragraphId")).thenReturn(ao1);
    WebSocketEndpoint conn = mock(WebSocketEndpoint.class);
    WebSocketEndpoint otherConn = mock(WebSocketEndpoint.class);

    final String mdMsg1 = notebookServer.serializeMessage(new Message(OP.ANGULAR_OBJECT_REMOVE)
            .put("angularObject", ao1)
            .put("interpreterGroupId", "mdGroup")
            .put("noteId", "noteId")
            .put("paragraphId", "paragraphId"));

    notebookServer.getConnectionManager().noteSocketMap.put("noteId", asList(conn, otherConn));

    // When
    notebookServer.angularObjectClientUnbind(conn, messageReceived);

    // Then
    verify(mdRegistry, never()).removeAndNotifyRemoteProcess(varName, "noteId", null);

    verify(otherConn).send(mdMsg1);
  }

  @Test
  public void testCreateNoteWithDefaultInterpreterId() throws IOException {
    // create two sockets and open it
    WebSocketEndpoint sock1 = createWebSocket();
    WebSocketEndpoint sock2 = createWebSocket();

    assertEquals(sock1, sock1);
    assertNotEquals(sock1, sock2);

    notebookServer.onOpen(sock1);
    notebookServer.onOpen(sock2);

    String noteName = "Note with millis " + System.currentTimeMillis();
    String defaultInterpreterId = "";
    List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
    if (settings.size() > 1) {
      defaultInterpreterId = settings.get(0).getId();
    }
    // create note from sock1
    notebookServer.onMessage(sock1,
        new Message(OP.NEW_NOTE)
        .put("name", noteName)
        .put("defaultInterpreterId", defaultInterpreterId).toJson());

    int sendCount = 2;
    if (ZeppelinConfiguration.create().isZeppelinNotebookCollaborativeModeEnable()) {
      sendCount++;
    }
    // expect the events are broadcasted properly
    verify(sock1, times(sendCount)).send(anyString());

    Note createdNote = null;
    for (Note note : notebook.getAllNotes()) {
      if (note.getName().equals(noteName)) {
        createdNote = note;
        break;
      }
    }

    if (settings.size() > 1) {
      assertEquals(notebook.getInterpreterSettingManager().getDefaultInterpreterSetting(
              createdNote.getId()).getId(), defaultInterpreterId);
    }
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testRuntimeInfos() throws IOException {
    // mock note
    String msg = "{\"op\":\"IMPORT_NOTE\",\"data\":" +
        "{\"note\":{\"paragraphs\": [{\"text\": \"Test " +
        "paragraphs import\"," + "\"progressUpdateIntervalMs\":500," +
        "\"config\":{},\"settings\":{}}]," +
        "\"name\": \"Test RuntimeInfos\",\"config\": " +
        "{}}}}";
    Message messageReceived = notebookServer.deserializeMessage(msg);
    Note note = null;
    ServiceContext context = new ServiceContext(AuthenticationInfo.ANONYMOUS, new HashSet<>());
    try {
      note = notebookServer.importNote(null, context, messageReceived);
    } catch (NullPointerException | IOException e) {
      fail("Failure happened: " + e.getMessage());
    }

      assertNotEquals(null, notebook.getNote(note.getId()));
    assertNotEquals(null, note.getParagraph(0));

    String nodeId = note.getId();
    String paragraphId = note.getParagraph(0).getId();

    // update RuntimeInfos
    Map<String, String> infos = new java.util.HashMap<>();
    infos.put("jobUrl", "jobUrl_value");
    infos.put("jobLabel", "jobLabel_value");
    infos.put("label", "SPARK JOB");
    infos.put("tooltip", "View in Spark web UI");
    infos.put("noteId", nodeId);
    infos.put("paraId", paragraphId);

    notebookServer.onParaInfosReceived(nodeId, paragraphId, "spark", infos);
    Paragraph paragraph = note.getParagraph(paragraphId);

    // check RuntimeInfos
    assertTrue(paragraph.getRuntimeInfos().containsKey("jobUrl"));
    List<Map<String,String>> list = paragraph.getRuntimeInfos().get("jobUrl").getValue();
    assertEquals(1, list.size());
    Map<String, String> map = list.get(0);
    assertEquals(2, map.size());
    assertEquals("jobUrl_value", map.get("jobUrl"));
    assertEquals("jobLabel_value", map.get("jobLabel"));
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testGetParagraphList() throws IOException {
    Note note = notebook.createNote("note1", anonymous);
    Paragraph p1 = note.addNewParagraph(anonymous);
    p1.setText("%md start remote interpreter process");
    p1.setAuthenticationInfo(anonymous);
    notebook.saveNote(note, anonymous);

    String noteId = note.getId();
    String user1Id = "user1", user2Id = "user2";

    // test user1 can get anonymous's note
    List<ParagraphInfo> paragraphList0 = null;
    try {
      paragraphList0 = notebookServer.getParagraphList(user1Id, noteId);
    } catch (TException e) {
      fail("Failure happened: " + e.getMessage());
    }
    assertNotNull(user1Id + " can get anonymous's note", paragraphList0);

    // test user1 cannot get user2's note
    authorizationService.setOwners(noteId, new HashSet<>(Arrays.asList(user2Id)));
    authorizationService.setReaders(noteId, new HashSet<>(Arrays.asList(user2Id)));
    authorizationService.setRunners(noteId, new HashSet<>(Arrays.asList(user2Id)));
    authorizationService.setWriters(noteId, new HashSet<>(Arrays.asList(user2Id)));
    List<ParagraphInfo> paragraphList1 = null;
    try {
      paragraphList1 = notebookServer.getParagraphList(user1Id, noteId);
    } catch (TException e) {
      fail("Failure happened: " + e.getMessage());
    }
    assertNull(user1Id + " cannot get " + user2Id + "'s note", paragraphList1);

    // test user1 can get user2's shared note
    authorizationService.setOwners(noteId, new HashSet<>(Arrays.asList(user2Id)));
    authorizationService.setReaders(noteId, new HashSet<>(Arrays.asList(user1Id, user2Id)));
    authorizationService.setRunners(noteId, new HashSet<>(Arrays.asList(user2Id)));
    authorizationService.setWriters(noteId, new HashSet<>(Arrays.asList(user2Id)));
    List<ParagraphInfo> paragraphList2 = null;
    try {
      paragraphList2 = notebookServer.getParagraphList(user1Id, noteId);
    } catch (TException e) {
      fail("Failure happened: " + e.getMessage());
    }
    assertNotNull(user1Id + " can get " + user2Id + "'s shared note", paragraphList2);
  }

  @Ignore(value="[ERROR] Crashed tests:\n" +
          "[ERROR] com.teragrep.zep_01.socket.NotebookServerTest\n" +
          "[ERROR] ExecutionException The forked VM terminated without properly saying goodbye. VM crash or System.exit called?\n")
  @Test
  public void testNoteRevision() throws IOException {
    Note note = notebook.createNote("note1", anonymous);
    assertEquals(0, note.getParagraphCount());
    Revision firstRevision = notebook.checkpointNote(note.getId(), note.getPath(), "first commit", AuthenticationInfo.ANONYMOUS);
    List<Revision> revisionList = notebook.listRevisionHistory(note.getId(), note.getPath(), AuthenticationInfo.ANONYMOUS);
    assertEquals(1, revisionList.size());
    assertEquals(firstRevision.id(), revisionList.get(0).id());
    assertEquals("first commit", revisionList.get(0).message());

    // add one new paragraph and commit it
    note.addNewParagraph(AuthenticationInfo.ANONYMOUS);
    notebook.saveNote(note, AuthenticationInfo.ANONYMOUS);
    assertEquals(1, note.getParagraphCount());
    Revision secondRevision = notebook.checkpointNote(note.getId(), note.getPath(), "second commit", AuthenticationInfo.ANONYMOUS);

    revisionList = notebook.listRevisionHistory(note.getId(), note.getPath(), AuthenticationInfo.ANONYMOUS);
    assertEquals(2, revisionList.size());
    assertEquals(secondRevision.id(), revisionList.get(0).id());
    assertEquals("second commit", revisionList.get(0).message());
    assertEquals(firstRevision.id(), revisionList.get(1).id());
    assertEquals("first commit", revisionList.get(1).message());

    // checkout the first commit
    note = notebook.getNoteByRevision(note.getId(), note.getPath(), firstRevision.id(), AuthenticationInfo.ANONYMOUS);
    assertEquals(0, note.getParagraphCount());
  }

  /**
   * COLLABORATIVE_MODE_STATUS messages should be sent when a user creates a notebook due to automatic connection
   */
  @Test
  public void testCollaborativeNoteCreation() {
    // Create connections
    final HashSet<Message.OP> collaborativeOPFilter = new HashSet<>();
    collaborativeOPFilter.add(OP.COLLABORATIVE_MODE_STATUS);
    final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(collaborativeOPFilter);
    final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(collaborativeOPFilter);
    final FilteringFakeNotebookSocket charlie = new FilteringFakeNotebookSocket(collaborativeOPFilter);
    notebookServer.onOpen(alice);
    notebookServer.onOpen(bob);
    notebookServer.onOpen(charlie);

    final String noteName = "Note with millis " + System.currentTimeMillis();
    final List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
    final String defaultInterpreterId = settings.size() > 1 ? settings.get(0).getId() : "";
    // alice creates note
    notebookServer.onMessage(alice,
            new Message(OP.NEW_NOTE)
                    .put("alicesNote", noteName)
                    .put("defaultInterpreterId", defaultInterpreterId).toJson());

    // NEW_NOTE sends one status message to alice only (creating a note automatically connects user to that note)
    // alice should get collaborative mode update
    Assertions.assertTrue(alice.sentMessages().get(0).data.containsKey("status"));
    Assertions.assertEquals(false,alice.sentMessages().get(0).data.get("status"));

    // bob and charlie should not get Collaborative mode status messages
    Assertions.assertEquals(0,bob.sentMessages().size());
    Assertions.assertEquals(0,charlie.sentMessages().size());

    // create note from charlie
    notebookServer.onMessage(charlie,
            new Message(OP.NEW_NOTE)
                    .put("charliesNote", noteName)
                    .put("defaultInterpreterId", defaultInterpreterId).toJson());

    // alice and bob should not get any additional COLLABORATIVE_MODE_STATUS messages when a user creates an unrelated note;
    Assertions.assertEquals(1,alice.sentMessages().size());
    Assertions.assertEquals(0,bob.sentMessages().size());

    // NEW_NOTE sends one status message to charlie only (creating a note automatically connects user to that note)
    // charlie should get collaborative mode update
    Assertions.assertTrue(charlie.sentMessages().get(0).data.containsKey("status"));
    Assertions.assertEquals(false,charlie.sentMessages().get(0).data.get("status"));

    // Make sure the notebooks were created successfully
    Assertions.assertEquals(2, notebook.getAllNotes().size());
  }

    @Test
    public void testCollaborativeNoteJoining() {
      // Create connections
      final HashSet<Message.OP> collaborativeOPFilter = new HashSet<>();
      collaborativeOPFilter.add(OP.COLLABORATIVE_MODE_STATUS);
      final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      final FilteringFakeNotebookSocket charlie = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      notebookServer.onOpen(alice);
      notebookServer.onOpen(bob);
      notebookServer.onOpen(charlie);

      // create one notebook
      final List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
      final String defaultInterpreterId = settings.size() > 1 ? settings.get(0).getId() : "";
      final Note note1 = Assertions.assertDoesNotThrow(() -> notebook.createNote("collaborativeNote1", defaultInterpreterId, AuthenticationInfo.ANONYMOUS));

      // Make sure the notebook was created successfully
      Assertions.assertEquals(1, notebook.getAllNotes().size());

      // Expect correct number of COLLABORATIVE_MODE_STATUS messages when a number of users join the same notebook.
      // Alice joins note1
      notebookServer.onMessage(alice, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // Each GET_NOTE should send one collaborative status update to each connected user.
      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(false,alice.sentMessages().get(0).data.get("status"));


      // Bob joins note1
      notebookServer.onMessage(bob, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // Alice and Bob should each receive a status update informing them of each other's presence.
      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,alice.sentMessages().get(1).data.get("status"));

      // bob should get collaborative mode update
      Assertions.assertTrue(bob.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(true,bob.sentMessages().get(0).data.get("status"));

      // Charlie joins note1
      notebookServer.onMessage(charlie, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(2).data.containsKey("status"));
      Assertions.assertEquals(true,alice.sentMessages().get(2).data.get("status"));

      // bob should get collaborative mode update
      Assertions.assertTrue(bob.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,bob.sentMessages().get(1).data.get("status"));

      // charlie should get collaborative mode update
      Assertions.assertTrue(charlie.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(true,charlie.sentMessages().get(0).data.get("status"));

    }

    @Test
    public void testCollaborativeNoteDisconnecting() {
      // Create connections
      final HashSet<Message.OP> collaborativeOPFilter = new HashSet<>();
      collaborativeOPFilter.add(OP.COLLABORATIVE_MODE_STATUS);
      final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      final FilteringFakeNotebookSocket charlie = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      notebookServer.onOpen(alice);
      notebookServer.onOpen(bob);
      notebookServer.onOpen(charlie);

      // create one notebook
      final List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
      final String defaultInterpreterId = settings.size() > 1 ? settings.get(0).getId() : "";
      final Note note1 = Assertions.assertDoesNotThrow(() -> notebook.createNote("collaborativeNote1", defaultInterpreterId, AuthenticationInfo.ANONYMOUS));

      // Make sure the notebook was created successfully
      Assertions.assertEquals(1, notebook.getAllNotes().size());

      // Connect each user to note1
      notebookServer.onMessage(alice, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());
      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(false,alice.sentMessages().get(0).data.get("status"));

      notebookServer.onMessage(bob, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,alice.sentMessages().get(1).data.get("status"));

      // bob should get collaboratibe mode update
      Assertions.assertTrue(bob.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(true,bob.sentMessages().get(0).data.get("status"));

      notebookServer.onMessage(charlie, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(2).data.containsKey("status"));
      Assertions.assertEquals(true,alice.sentMessages().get(2).data.get("status"));

      // bob should get collaborative mode update
      Assertions.assertTrue(bob.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,bob.sentMessages().get(1).data.get("status"));

      // charlie should get collaborative mode update
      Assertions.assertTrue(charlie.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(true,charlie.sentMessages().get(0).data.get("status"));


      // Alice disconnects
      notebookServer.onClose(alice, 1, "disconnect");
      // only Bob and Charlie should be notified that Alice has left.

      // bob should get collaborative mode update
      Assertions.assertTrue(bob.sentMessages().get(2).data.containsKey("status"));
      Assertions.assertEquals(true,bob.sentMessages().get(2).data.get("status"));

      // charlie should get collaborative mode update
      Assertions.assertTrue(charlie.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,charlie.sentMessages().get(1).data.get("status"));

      // alice should not get collaborative mode update
      Assertions.assertEquals(3,alice.sentMessages().size());

      // Bob disconnects
      notebookServer.onClose(bob, 1, "disconnect");
      // only charlie should be notified that Bob has left.

      // charlie should get collaborative mode update
      Assertions.assertTrue(charlie.sentMessages().get(2).data.containsKey("status"));
      Assertions.assertEquals(false,charlie.sentMessages().get(2).data.get("status"));

      // alice should not get collaborative mode update
      Assertions.assertEquals(3,alice.sentMessages().size());
      // bob should not get collaborative mode update
      Assertions.assertEquals(3,bob.sentMessages().size());
    }

  @Test
  public void testCollaborativeNoteLeaving() {
    // Create connections
    final HashSet<Message.OP> collaborativeOPFilter = new HashSet<>();
    collaborativeOPFilter.add(OP.COLLABORATIVE_MODE_STATUS);
    final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(collaborativeOPFilter);
    final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(collaborativeOPFilter);
    final FilteringFakeNotebookSocket charlie = new FilteringFakeNotebookSocket(collaborativeOPFilter);
    notebookServer.onOpen(alice);
    notebookServer.onOpen(bob);
    notebookServer.onOpen(charlie);

    // create one notebook
    final List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
    final String defaultInterpreterId = settings.size() > 1 ? settings.get(0).getId() : "";
    final Note note1 = Assertions.assertDoesNotThrow(() -> notebook.createNote("collaborativeNote1", defaultInterpreterId, AuthenticationInfo.ANONYMOUS));

    // Make sure the notebook was created successfully
    Assertions.assertEquals(1, notebook.getAllNotes().size());

    // Connect each user to note1
    notebookServer.onMessage(alice, new Message(OP.GET_NOTE)
            .put("id", note1.getId()).toJson());
    // alice should get collaborative mode update
    Assertions.assertTrue(alice.sentMessages().get(0).data.containsKey("status"));
    Assertions.assertEquals(false,alice.sentMessages().get(0).data.get("status"));

    notebookServer.onMessage(bob, new Message(OP.GET_NOTE)
            .put("id", note1.getId()).toJson());
    // alice and bob should get collaborative mode update
    Assertions.assertTrue(alice.sentMessages().get(1).data.containsKey("status"));
    Assertions.assertEquals(true,alice.sentMessages().get(1).data.get("status"));

    Assertions.assertTrue(bob.sentMessages().get(0).data.containsKey("status"));
    Assertions.assertEquals(true,bob.sentMessages().get(0).data.get("status"));

    notebookServer.onMessage(charlie, new Message(OP.GET_NOTE)
            .put("id", note1.getId()).toJson());
    // alice, bob and charlie should get collaborative mode update

    Assertions.assertTrue(alice.sentMessages().get(2).data.containsKey("status"));
    Assertions.assertEquals(true,alice.sentMessages().get(2).data.get("status"));

    Assertions.assertTrue(bob.sentMessages().get(1).data.containsKey("status"));
    Assertions.assertEquals(true,bob.sentMessages().get(1).data.get("status"));

    Assertions.assertTrue(charlie.sentMessages().get(0).data.containsKey("status"));
    Assertions.assertEquals(true,charlie.sentMessages().get(0).data.get("status"));

    // Alice returns to home page
    notebookServer.onMessage(alice, new Message(OP.LIST_NOTES)
            .toJson());
    // Bob and Charlie should be notified that Alice has left.
    Assertions.assertTrue(bob.sentMessages().get(2).data.containsKey("status"));
    Assertions.assertEquals(true,bob.sentMessages().get(2).data.get("status"));

    Assertions.assertTrue(charlie.sentMessages().get(1).data.containsKey("status"));
    Assertions.assertEquals(true,charlie.sentMessages().get(1).data.get("status"));

    // alice should not get collaborative mode update
    Assertions.assertEquals(3, alice.sentMessages().size());
    // Charlie returns to home page
    notebookServer.onMessage(charlie, new Message(OP.LIST_NOTES)
            .toJson());

    // Bob should be notified that Charlie has left.
    Assertions.assertTrue(bob.sentMessages().get(3).data.containsKey("status"));
    Assertions.assertEquals(false,bob.sentMessages().get(3).data.get("status"));

    // alice should not get collaborative mode update
    Assertions.assertEquals(3, alice.sentMessages().size());
    // charlie should not get collaborative mode update
    Assertions.assertEquals(2, charlie.sentMessages().size());
  }

    @Test
    public void testSwitchingCollaborativeNote(){

      final HashSet<Message.OP> collaborativeOPFilter = new HashSet<>();
      collaborativeOPFilter.add(OP.COLLABORATIVE_MODE_STATUS);
      final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      final FilteringFakeNotebookSocket charlie = new FilteringFakeNotebookSocket(collaborativeOPFilter);
      notebookServer.onOpen(alice);
      notebookServer.onOpen(bob);
      notebookServer.onOpen(charlie);

      // create two notebooks
      final List<InterpreterSetting> settings = notebook.getInterpreterSettingManager().get();
      final String defaultInterpreterId = settings.size() > 1 ? settings.get(0).getId() : "";
      final Note note1 = Assertions.assertDoesNotThrow(() -> notebook.createNote("collaborativeNote1", defaultInterpreterId, AuthenticationInfo.ANONYMOUS));
      final Note note2 = Assertions.assertDoesNotThrow(() -> notebook.createNote("collaborativeNote2", defaultInterpreterId, AuthenticationInfo.ANONYMOUS));

      // Make sure the notebook was created successfully
      Assertions.assertEquals(2, notebook.getAllNotes().size());


      // Each user should receive one update as they join the notebooks. Alice should receive one extra from Bob joining
      // Connect Alice and Bob to note1
      notebookServer.onMessage(alice, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // alice should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(false,alice.sentMessages().get(0).data.get("status"));

      notebookServer.onMessage(bob, new Message(OP.GET_NOTE)
              .put("id", note1.getId()).toJson());

      // alice and bob should get collaborative mode update
      Assertions.assertTrue(alice.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,alice.sentMessages().get(1).data.get("status"));

      Assertions.assertTrue(bob.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(true,bob.sentMessages().get(0).data.get("status"));

      // Connect Charlie to note2
      notebookServer.onMessage(charlie, new Message(OP.GET_NOTE)
              .put("id", note2.getId()).toJson());

      Assertions.assertTrue(charlie.sentMessages().get(0).data.containsKey("status"));
      Assertions.assertEquals(false,charlie.sentMessages().get(0).data.get("status"));

      // Alice switches from note1 to note2
      notebookServer.onMessage(alice, new Message(OP.GET_NOTE)
              .put("id", note2.getId()).toJson());

      // Alice and Charlie should both receive a COLLABORATIVE_STATUS_MESSAGE as they join the notebook with Charlie.
      Assertions.assertTrue(alice.sentMessages().get(2).data.containsKey("status"));
      Assertions.assertEquals(true,alice.sentMessages().get(2).data.get("status"));
      Assertions.assertTrue(charlie.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(true,charlie.sentMessages().get(1).data.get("status"));

      // Bob should receive one too as Alice left their notebook.
      Assertions.assertTrue(bob.sentMessages().get(1).data.containsKey("status"));
      Assertions.assertEquals(false,bob.sentMessages().get(1).data.get("status"));
  }

  @Test
  public void testParagraphOutputIsBroadcast() {
    final HashSet<Message.OP> filter = new HashSet<>();
    filter.add(OP.PARAGRAPH_OUTPUT);
    final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(filter);
    final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(filter);
    final FilteringFakeNotebookSocket charlie = new FilteringFakeNotebookSocket(filter);
    notebookServer.onOpen(alice);
    notebookServer.onOpen(bob);
    notebookServer.onOpen(charlie);

    final String defaultInterpreterId = "test";
    notebookServer.onMessage(alice, new Message(OP.NEW_NOTE).put("defaultInterpreterGroup",defaultInterpreterId).toJson());
    notebookServer.onMessage(alice, new Message(OP.INSERT_PARAGRAPH).put("index",0).toJson());
    Assertions.assertEquals(1,notebook.getAllNotes().size());

    final Note note = notebook.getAllNotes().get(0);
    final Paragraph paragraph = note.getParagraph(0);

    // bob joins note
    notebookServer.onMessage(bob, new Message(OP.GET_NOTE).put("id",note.getId()).toJson());

    notebookServer.onMessage(alice, new Message(OP.COMMIT_PARAGRAPH)
            .put("id",paragraph.getId())
            .put("title","")
            .put("config",new HashMap<>())
            .put("params",new HashMap<>())
            .put("paragraph","%test.dpl\nsomeText").toJson());
    final Properties properties = new Properties();
    // removing this property causes a ClassNotFoundException for RemoteInterpreterServer
    properties.put("CLASSPATH", System.getProperty("java.class.path"));
    Assertions.assertDoesNotThrow(()->notebook.getInterpreterSettingManager().getInterpreterGroupById("test-shared_process").getOrCreateInterpreterProcess("alice",properties));

    // alice runs paragraph
    // paragraph must be run before formatting, since interpreter instances are created on paragraph execution
    final String expectedOutput = Json.createObjectBuilder().add("data",2).build().toString();
    notebookServer.onMessage(alice, new Message(OP.RUN_PARAGRAPH)
            .put("id",paragraph.getId())
            .put("noteId",note.getId())
            .put("title","")
            .put("config",new HashMap<>())
            .put("params",new HashMap<>())
            .put("paragraph","%test.dpl"+expectedOutput).toJson());

    // Paragraph executes asynchronously, so we must wait for it to finish. If it takes too long, fail the test.
    final int executionTimeoutMs = 5000;
    final Instant endTime = Instant.now().plus(executionTimeoutMs, ChronoUnit.MILLIS);
    while(!paragraph.getStatus().isCompleted()) {
      if(Instant.now().isAfter(endTime)){
        Assertions.fail("Test execution timed out!");
      }
    }

    // FakeRemoteInterpreter execution should output proper data
    Assertions.assertEquals(expectedOutput, paragraph.getReturn().message().get(0).getData());
    Assertions.assertEquals(InterpreterResult.Type.DATATABLES, paragraph.getReturn().message().get(0).getType());

    // alice and bob should receive one output message for each batch sent by interpreter
    Assertions.assertEquals(3,alice.sentMessages().size());
    Assertions.assertEquals(3,bob.sentMessages().size());
    // charlie should not receive such a message as they are not connected to the same notebook
    Assertions.assertEquals(0,charlie.sentMessages().size());

    // format note from alice
    notebookServer.onMessage(alice,
            new Message(OP.PARAGRAPH_OUTPUT_REQUEST)
                    .put("noteId", note.getId())
                    .put("paragraphId",paragraph.getId())
                    .put("options", "{}")
                    .withMsgId("msgId").toJson());
    // alice and bob should receive additional PARAGRAPH_OUTPUT
    Assertions.assertEquals(4,alice.sentMessages().size());
    Assertions.assertEquals(4,bob.sentMessages().size());
    // charlie should not receive such a message as they are not connected to the same notebook
    Assertions.assertEquals(0,charlie.sentMessages().size());
  }


  @Test
  public void testParagraphOutputSavesResult() {
    final WebSocketEndpoint alice = createWebSocket();
    notebookServer.onOpen(alice);

    final String defaultInterpreterId = "test";
    notebookServer.onMessage(alice, new Message(OP.NEW_NOTE).put("defaultInterpreterGroup",defaultInterpreterId).toJson());
    notebookServer.onMessage(alice, new Message(OP.INSERT_PARAGRAPH).put("index",0).toJson());
    Assertions.assertEquals(1,notebook.getAllNotes().size());

    final Note note = notebook.getAllNotes().get(0);
    final Paragraph paragraph = note.getParagraph(0);

    notebookServer.onMessage(alice, new Message(OP.COMMIT_PARAGRAPH)
            .put("id",paragraph.getId())
            .put("title","")
            .put("config",new HashMap<>())
            .put("params",new HashMap<>())
            .put("paragraph","%test\nsomeText").toJson());
    final Properties properties = new Properties();
    // removing this property causes a ClassNotFoundException for RemoteInterpreterServer
    properties.put("CLASSPATH", System.getProperty("java.class.path"));
    Assertions.assertDoesNotThrow(()->notebook.getInterpreterSettingManager().getInterpreterGroupById("test-shared_process").getOrCreateInterpreterProcess("alice",properties));

    // alice runs paragraph
    // paragraph must be run before formatting, since interpreter instances are created on paragraph execution
    final String expectedOutput = Json.createObjectBuilder().add("data",2).build().toString();
    notebookServer.onMessage(alice, new Message(OP.RUN_PARAGRAPH)
            .put("id",paragraph.getId())
            .put("noteId",note.getId())
            .put("title","")
            .put("config",new HashMap<>())
            .put("params",new HashMap<>())
            .put("paragraph","%test.dpl"+expectedOutput).toJson());

    // Paragraph executes asynchronously, so we must wait for it to finish. If it takes too long, fail the test.
    final int executionTimeoutMs = 5000;
    final Instant endTime = Instant.now().plus(executionTimeoutMs, ChronoUnit.MILLIS);
    while(!paragraph.getStatus().isCompleted()) {
      if(Instant.now().isAfter(endTime)){
        Assertions.fail("Test execution timed out!");
      }
    }

    // FakeRemoteInterpreter execution should output proper data
    Assertions.assertEquals(expectedOutput, paragraph.getReturn().message().get(0).getData());
    Assertions.assertEquals(InterpreterResult.Type.DATATABLES, paragraph.getReturn().message().get(0).getType());

    // format note from alice
    notebookServer.onMessage(alice,
            new Message(OP.PARAGRAPH_OUTPUT_REQUEST)
                    .put("noteId", note.getId())
                    .put("paragraphId",paragraph.getId())
                    .put("options", "{}")
                    .withMsgId("msgId").toJson());

    // new reformatted output data (created by FakeRemoteInterpreter.formatDataset()) should be within paragraph's result after reformatting
    String expectedReformattedData = Json.createObjectBuilder().add("data","consider yourself reformatted").add("type",InterpreterResult.Type.DATATABLES.label).build().toString();
    Assertions.assertEquals(expectedReformattedData, paragraph.getReturn().message().get(0).getData());
  }


  @Test
  public void testParagraphOutputSavesResultAfterFinalBatch() {
    final Set<Message.OP> filteredOps = new HashSet<>();
    filteredOps.add(OP.PARAGRAPH_OUTPUT);
    final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(filteredOps);
    notebookServer.onOpen(alice);

    final String defaultInterpreterId = "test";
    notebookServer.onMessage(alice, new Message(OP.NEW_NOTE).put("defaultInterpreterGroup",defaultInterpreterId).toJson());
    notebookServer.onMessage(alice, new Message(OP.INSERT_PARAGRAPH).put("index",0).toJson());
    Assertions.assertEquals(1,notebook.getAllNotes().size());

    final Note note = notebook.getAllNotes().get(0);
    final Paragraph paragraph = note.getParagraph(0);

    notebookServer.onMessage(alice, new Message(OP.COMMIT_PARAGRAPH)
            .put("id",paragraph.getId())
            .put("title","")
            .put("config",new HashMap<>())
            .put("params",new HashMap<>())
            .put("paragraph","%test\nsomeText").toJson());
    final Properties properties = new Properties();

    properties.put("CLASSPATH", System.getProperty("java.class.path"));
    Assertions.assertDoesNotThrow(()->notebook.getInterpreterSettingManager().getInterpreterGroupById("test-shared_process").getOrCreateInterpreterProcess("alice",properties));

    // alice starts running of paragraph
    final String expectedOutput = "batch 0: {\"data\":\"someData\",\"type\":\"text\"}batch 1: {\"data\":\"someData\",\"type\":\"text\"}batch 2: {\"data\":\"someData\",\"type\":\"text\"}";
    notebookServer.onMessage(alice, new Message(OP.RUN_PARAGRAPH)
            .put("id", paragraph.getId())
            .put("noteId", note.getId())
            .put("title", "")
            .put("config", new HashMap<>())
            .put("params", new HashMap<>())
            .put("paragraph", "%test.dpl\n" + expectedOutput).toJson());
    Instant timeout = Instant.now().plusMillis(5000);
    while (alice.sentMessages().size() < 3){
      // wait until 3 batches of data arrive
      if(Instant.now().isAfter(timeout)){
        Assertions.fail("Timeout before all batches of data arrived from interpreter!");
      }
    }

    Assertions.assertEquals(3,alice.sentMessages().size());
    // format note from alice
    notebookServer.onMessage(alice,
            new Message(OP.PARAGRAPH_OUTPUT_REQUEST)
                    .put("noteId", note.getId())
                    .put("paragraphId",paragraph.getId())
                    .put("options", "{}")
                    .withMsgId("msgId").toJson());
    final String expected = Json.createObjectBuilder()
            .add("data","consider yourself reformatted")
            .add("type","dataTables")
            .build().toString();

    timeout = Instant.now().plusMillis(5000);
    while (alice.sentMessages().size() < 4){
      // wait until output request is responded to
      Assertions.assertNotEquals(Job.Status.FINISHED,paragraph.getStatus());
      if(Instant.now().isAfter(timeout)){
        Assertions.fail("Timeout before formatting response arrived from interpreter!");
      }
    }
    Assertions.assertEquals(4,alice.sentMessages().size());
    // Final output saved to paragraph should be the one from paragraph format request.
    Assertions.assertEquals(expected,paragraph.getReturn().message().get(0).getData());

    timeout = Instant.now().plusMillis(5000);
    // wait until paragraph status is set to FINISHED
    while (!paragraph.getStatus().isCompleted()){
      if(Instant.now().isAfter(timeout)){
        Assertions.fail("Timeout before paragraph was updated to FINISHED status!");
      }
    }
    Assertions.assertEquals(expected,paragraph.getReturn().message().get(0).getData());
  }


  // When requesting a list of notes, a NOTES_INFO message should be received normally
  @Test
  public void testNotesInfoMessages(){
    final Set<Message.OP> filteredOps = new HashSet<>();
    filteredOps.add(OP.NOTES_INFO);
    final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(filteredOps);
    notebookServer.onOpen(alice);
    notebookServer.onMessage(alice, new Message(OP.LIST_NOTES).toJson());

    Assertions.assertEquals(1,alice.sentMessages().size());
    Assertions.assertEquals(OP.NOTES_INFO,alice.sentMessages().get(0).op);
  }

  // When renaming a notebook, NOTES_INFO messages should not be sent, as they clear the results from the UI.
  // Updates to notebook names should be broadcast in separate NOTEBOOK_INDEX_LIST_UPDATE messages
  @Test
  public void testNotebookIndexListUpdateBroadcast(){
    Note note = Assertions.assertDoesNotThrow(()->notebook.createNote("originalNote",AuthenticationInfo.ANONYMOUS));
    String noteId = note.getId();
    final Set<Message.OP> filteredOps = new HashSet<>();
    filteredOps.add(OP.NOTEBOOK_INDEX_LIST_UPDATE);
    filteredOps.add(OP.NOTES_INFO);
    final FilteringFakeNotebookSocket alice = new FilteringFakeNotebookSocket(filteredOps);
    final FilteringFakeNotebookSocket bob = new FilteringFakeNotebookSocket(filteredOps);
    notebookServer.onOpen(alice);
    notebookServer.onOpen(bob);

    Message aliceGetNote = new Message(OP.GET_NOTE).put("id",noteId);
    Message bobGetNote = new Message(OP.GET_NOTE).put("id",noteId);
    aliceGetNote.principal = "alice";
    bobGetNote.principal = "bob";
    aliceGetNote.ticket = TicketContainer.instance.getTicketEntry("alice", Collections.singleton("admin")).getTicket();
    bobGetNote.ticket = TicketContainer.instance.getTicketEntry("bob", Collections.singleton("admin")).getTicket();
    notebookServer.onMessage(alice, aliceGetNote.toJson());
    notebookServer.onMessage(bob, bobGetNote.toJson());

    notebookServer.onMessage(alice, new Message(OP.NOTE_RENAME).put("id",noteId).put("name","renamedNote").toJson());
    Assertions.assertEquals(1,alice.sentMessages().size());
    Assertions.assertEquals(1,bob.sentMessages().size());
    Assertions.assertEquals(OP.NOTEBOOK_INDEX_LIST_UPDATE,alice.sentMessages().get(0).op);
    Assertions.assertEquals(OP.NOTEBOOK_INDEX_LIST_UPDATE,bob.sentMessages().get(0).op);

  }

  private WebSocketEndpoint createWebSocket() {
    WebSocketEndpoint sock = mock(WebSocketEndpoint.class);
    when(sock.getRequest()).thenReturn(mockRequest);
    when(sock.username()).thenReturn(new UsernameAnonymous());
    return sock;
  }
}
