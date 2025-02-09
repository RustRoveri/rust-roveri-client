use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use eframe::egui::Widget;
use postcard::{from_bytes, to_allocvec};
use rust_roveri_api::ChatRequest;
use rust_roveri_api::ChatResponse;
use rust_roveri_api::ClientGui;
use rust_roveri_api::ClientGuiMessage;
use rust_roveri_api::ClientListError;
use rust_roveri_api::GuiClientMessage;
use rust_roveri_api::LoginError;
use rust_roveri_api::LogoutError;
use rust_roveri_api::MessageError;
use rust_roveri_api::Password;
use rust_roveri_api::RegisterError;
use rust_roveri_api::Request;
use rust_roveri_api::Response;
use rust_roveri_api::UserName;
use std::collections::VecDeque;
use wg_2024::network::NodeId;

enum ChatEvent {
    SetPage(Box<dyn ChatPage>),
    Signup(NodeId, UserName, Password),
    Login(NodeId, UserName, Password),
    Logout(NodeId, UserName),
    ClientList(NodeId, UserName),
    SendMessage(NodeId, UserName, UserName, String),
    Error(String),
}

type ChatEvents = VecDeque<ChatEvent>;

pub struct Chat {
    message_sender: Sender<GuiClientMessage>,
    message_receiver: Receiver<ClientGuiMessage>,
    events: ChatEvents,
    page: Box<dyn ChatPage>,

    // Error message
    error: String,
    error_show: bool,
}

impl Chat {
    /// Creates a new `Chat` instance.
    ///
    /// # Arguments
    ///
    /// * `message_sender` - A `Sender` for sending messages to the GUI client.
    /// * `message_receiver` - A `Receiver` for receiving messages from the GUI client.
    ///
    /// # Returns
    ///
    /// A new `Chat` instance.
    pub fn new(
        message_sender: Sender<GuiClientMessage>,
        message_receiver: Receiver<ClientGuiMessage>,
    ) -> Self {
        Self {
            message_sender,
            message_receiver,
            events: VecDeque::new(),
            page: LoginPage::new(),
            error: String::new(),
            error_show: false,
        }
    }

    /// Sends a chat request to the specified server.
    ///
    /// # Arguments
    ///
    /// * `server` - The `NodeId` of the server to send the request to.
    /// * `request` - The `ChatRequest` to be sent.
    fn send_request(&mut self, server: NodeId, request: ChatRequest) {
        println!("Sending request {:?} to {}", request, server);
        if let Ok(bytes) = to_allocvec(&Request::Chat(request)) {
            let message = GuiClientMessage::Message {
                dst: server,
                data: bytes,
            };
            if self.message_sender.send(message).is_err() {
                self.events.push_back(ChatEvent::Error(
                    "Could not send message to client".to_string(),
                ));
            }
        } else {
            self.events
                .push_back(ChatEvent::Error("Could not serialize request".to_string()));
        }
    }

    /// Handles a response from the server.
    ///
    /// # Arguments
    ///
    /// * `server` - The `NodeId` of the server that sent the response.
    /// * `response` - The response data as a `Vec<u8>`.
    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) {
        let Ok(Response::Chat(response)) = from_bytes::<Response>(&response) else {
            self.events.push_back(ChatEvent::Error(format!(
                "Malformed response received by <NodeId> '{}'",
                server
            )));
            return;
        };

        match response {
            ChatResponse::ClientList(username, clients) => {
                self.page
                    .receive_clients(&mut self.events, server, username, clients);
            }

            ChatResponse::ClientListFailure(username, error) => match error {
                ClientListError::NotLogged => self.events.push_back(ChatEvent::Error(format!(
                    "User '{}' is not logged, could not get client list",
                    username
                ))),
            },

            ChatResponse::RegisterFailure(username, error) => match error {
                RegisterError::AlreadyRegistered => self.events.push_back(ChatEvent::Error(
                    format!("User '{}' already registered", username),
                )),
            },

            ChatResponse::LoginFailure(username, error) => match error {
                LoginError::NotRegistered => self.events.push_back(ChatEvent::Error(format!(
                    "User '{}' is not registered",
                    username
                ))),
                LoginError::AlreadyLogged => self.events.push_back(ChatEvent::Error(format!(
                    "User '{}' is already logged",
                    username
                ))),
                LoginError::WrongPassword => self.events.push_back(ChatEvent::Error(format!(
                    "Wrong password for user '{}'",
                    username
                ))),
            },

            ChatResponse::LogoutFailure(username, error) => match error {
                LogoutError::NotRegistered => self.events.push_back(ChatEvent::Error(format!(
                    "User '{}' is not registered, could not log out",
                    username
                ))),
                LogoutError::NotLogged => self.events.push_back(ChatEvent::Error(format!(
                    "User '{}' is not logged, could not log out",
                    username
                ))),
                LogoutError::InvalidNodeId => self.events.push_back(ChatEvent::Error(format!(
                    "Current <NodeId> does not belong to user '{}', could not log out",
                    username,
                ))),
            },

            ChatResponse::LogoutSuccess(username) => {
                log::info!("User '{}' logged out correctly", username);
            }

            ChatResponse::Message(username, message) => {
                self.page.receive_message(username, message);
            }

            ChatResponse::MessageFailure(error) => match error {
                MessageError::RecipientNotLogged(username) => {
                    self.events.push_back(ChatEvent::Error(format!(
                        "Recipient '{}' is not logged in, could not forward message",
                        username,
                    )))
                }
                MessageError::RecipientNotRegistered(username) => {
                    self.events.push_back(ChatEvent::Error(format!(
                        "Recipient '{}' is not registered, could not forward message",
                        username,
                    )))
                }
                MessageError::SenderNotLogged(username) => {
                    self.events.push_back(ChatEvent::Error(format!(
                        "Sender '{}' is not logged in, could not send message",
                        username,
                    )))
                }
            },

            ChatResponse::InternalServerError(message) => {
                self.events.push_back(ChatEvent::Error(message));
            }
        }
    }
}

impl ClientGui for Chat {
    /// Renders the UI for the chat application.
    ///
    /// # Arguments
    ///
    /// * `ctx` - The `egui::Context` for rendering the UI.
    /// * `ui` - The `egui::Ui` for rendering the UI elements.
    fn ui(&mut self, ctx: &egui::Context, ui: &mut egui::Ui) {
        // Use dynamic dispatch to draw page
        self.page.ui(&mut self.events, ctx, ui);

        // Draw alert
        if self.error_show {
            egui::Window::new("Error")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, egui::vec2(0.0, 0.0))
                .show(ctx, |ui| {
                    ui.label(&self.error);
                    if ui.button("Ok").clicked() {
                        self.error_show = false;
                    }
                });
        }

        // Receive message
        if let Ok(message) = self.message_receiver.try_recv() {
            match message {
                ClientGuiMessage::Message { src, data } => self.handle_response(src, data),
                ClientGuiMessage::DestinationNotFound => self.events.push_back(ChatEvent::Error(
                    "Destination not found, the request was taking too much time".to_string(),
                )),
                ClientGuiMessage::DestinationIsClient => self
                    .events
                    .push_back(ChatEvent::Error("Destination is client".to_string())),
            }
        }

        // Handle events
        while let Some(event) = self.events.pop_front() {
            match event {
                ChatEvent::Signup(server, username, password) => {
                    self.send_request(server, ChatRequest::Register(username, password));
                }
                ChatEvent::Login(server, username, password) => {
                    self.send_request(server, ChatRequest::Login(username, password));
                }
                ChatEvent::Logout(server, username) => {
                    self.send_request(server, ChatRequest::Logout(username));
                }
                ChatEvent::ClientList(server, username) => {
                    self.send_request(server, ChatRequest::ClientList(username));
                }
                ChatEvent::SendMessage(server, src, dst, message) => {
                    self.send_request(server, ChatRequest::Message(src, dst, message));
                }
                ChatEvent::Error(message) => {
                    self.error = message;
                    self.error_show = true;
                }
                ChatEvent::SetPage(page) => {
                    self.page = page;
                }
            }
        }
    }
}

/// A trait for chat pages that implement different views for the chat application.
trait ChatPage {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context, ui: &mut egui::Ui);

    fn receive_clients(
        &mut self,
        events: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    );

    // If you are not in the MessagesPage you should ignore messages
    fn receive_message(&mut self, _sender: UserName, _content: String) {
        log::info!("Ignoring message")
    }
}

#[derive(Clone)]
struct SignupPage {
    server: String,
    username: String,
    password: String,
    password_repeat: String,
    showing: bool,
    showing_repeat: bool,
}

impl SignupPage {
    fn new() -> Box<dyn ChatPage> {
        Box::new(Self {
            server: String::new(),
            username: String::new(),
            password: String::new(),
            password_repeat: String::new(),
            showing: false,
            showing_repeat: false,
        })
    }
}

impl ChatPage for SignupPage {
    fn ui(&mut self, events: &mut ChatEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading("Sign up to a chat server");

        ui.horizontal(|ui| {
            ui.text_edit_singleline(&mut self.server);
            ui.label("<NodeId>");
        });

        ui.horizontal(|ui| {
            ui.text_edit_singleline(&mut self.username);
            ui.label("<UserName>");
        });

        ui.horizontal(|ui| {
            ui.add(egui::TextEdit::singleline(&mut self.password).password(!self.showing));
            ui.label("<Password>");
            self.showing = ui.button("Show").is_pointer_button_down_on();
        });

        ui.horizontal(|ui| {
            ui.add(
                egui::TextEdit::singleline(&mut self.password_repeat)
                    .password(!self.showing_repeat),
            );
            ui.label("Repeat <Password>");
            self.showing_repeat = ui.button("Show").is_pointer_button_down_on();
        });

        if ui.button("Sign up").clicked() {
            if let Ok(server) = self.server.parse::<NodeId>() {
                if self.password == self.password_repeat {
                    events.push_back(ChatEvent::Signup(
                        server,
                        self.username.clone(),
                        self.password.clone(),
                    ));
                } else {
                    events.push_back(ChatEvent::Error("Passwords do not match".to_string()));
                }
            } else {
                events.push_back(ChatEvent::Error(format!(
                    "<NodeId> '{}' is not valid",
                    self.server
                )));
            }
        }

        if ui.link("Or log in").clicked() {
            events.push_back(ChatEvent::SetPage(LoginPage::new()));
        }
    }

    fn receive_clients(
        &mut self,
        events: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    ) {
        events.push_back(ChatEvent::SetPage(ClientsPage::new(
            server, username, clients,
        )));
    }
}

struct LoginPage {
    server: String,
    username: String,
    password: String,
    showing: bool,
}

impl LoginPage {
    fn new() -> Box<dyn ChatPage> {
        Box::new(Self {
            server: String::new(),
            username: String::new(),
            password: String::new(),
            showing: false,
        })
    }
}

impl ChatPage for LoginPage {
    fn ui(&mut self, events: &mut ChatEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading("Log into a chat server");

        ui.horizontal(|ui| {
            ui.text_edit_singleline(&mut self.server);
            ui.label("<NodeId>");
        });

        ui.horizontal(|ui| {
            ui.text_edit_singleline(&mut self.username);
            ui.label("<UserName>");
        });

        ui.horizontal(|ui| {
            ui.add(egui::TextEdit::singleline(&mut self.password).password(!self.showing));
            ui.label("<Password>");
            self.showing = ui.button("Show").is_pointer_button_down_on();
        });

        if ui.button("Login").clicked() {
            if let Ok(server) = self.server.parse::<NodeId>() {
                events.push_back(ChatEvent::Login(
                    server,
                    self.username.clone(),
                    self.password.clone(),
                ));
            } else {
                events.push_back(ChatEvent::Error(format!(
                    "{} is not a <NodeId>",
                    self.server
                )));
            }
        }

        if ui.link("Or sign up").clicked() {
            events.push_back(ChatEvent::SetPage(SignupPage::new()));
        }
    }

    fn receive_clients(
        &mut self,
        events: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    ) {
        events.push_back(ChatEvent::SetPage(ClientsPage::new(
            server, username, clients,
        )));
    }
}

#[derive(Clone)]
struct ClientsPage {
    server: NodeId,
    username: UserName,
    clients: Vec<UserName>,
}

impl ClientsPage {
    fn new(server: NodeId, username: UserName, clients: Vec<UserName>) -> Box<dyn ChatPage> {
        Box::new(Self {
            server,
            username,
            clients,
        })
    }
}

impl ChatPage for ClientsPage {
    fn ui(&mut self, events: &mut ChatEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading(format!("Client list for server '{}'", self.server));
        if ui.button("Log out").clicked() {
            events.push_back(ChatEvent::Logout(self.server, self.username.clone()));
            events.push_back(ChatEvent::SetPage(LoginPage::new()));
        }
        if ui.button("Refresh").clicked() {
            events.push_back(ChatEvent::ClientList(self.server, self.username.clone()));
        }
        for client in self.clients.iter() {
            if ui.link(client).clicked() {
                events.push_back(ChatEvent::SetPage(MessagesPage::new(
                    self.server,
                    self.username.clone(),
                    client.clone(),
                )));
            }
        }
    }

    fn receive_clients(
        &mut self,
        _: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    ) {
        self.server = server;
        self.username = username;
        self.clients = clients;
    }
}

#[derive(Clone)]
struct Message {
    me: bool,
    content: String,
}

struct MessagesPage {
    server: NodeId,
    src: UserName,
    dst: UserName,
    messages: Vec<Message>,
    message: String,
}

impl MessagesPage {
    fn new(server: NodeId, src: UserName, dst: UserName) -> Box<dyn ChatPage> {
        Box::new(Self {
            server,
            src,
            dst,
            messages: Vec::new(),
            message: String::new(),
        })
    }
}

impl ChatPage for MessagesPage {
    fn ui(&mut self, events: &mut ChatEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading(format!(
            "Chatting with '{}' at '{}'",
            &self.dst, &self.server
        ));

        egui::ScrollArea::vertical().stick_to_bottom(true).show(ui, |ui| {
            ui.set_width(ui.available_width());

            for message in self.messages.iter() {
                if message.me {
                    ui.label(egui::RichText::new(format!("Me: {}", &message.content)).strong());
                } else {
                    ui.label(&message.content);
                }
            }
        });

        ui.horizontal(|ui| {
            // Create logout button
            let logout = egui::Button::new("Log out").ui(ui);

            // Create goback button
            let goback = egui::Button::new("Go back").ui(ui);

            // Create submit button
            let submit = egui::Button::new("Submit").ui(ui);

            // Create message bar
            ui.add(egui::TextEdit::singleline(&mut self.message).desired_width(f32::INFINITY));

            if logout.clicked() {
                events.push_back(ChatEvent::Logout(self.server, self.src.clone()));
                events.push_back(ChatEvent::SetPage(LoginPage::new()));
            }

            if goback.clicked() {
                events.push_back(ChatEvent::ClientList(self.server, self.src.clone()))
            }

            if !self.message.is_empty() && submit.clicked() {
                events.push_back(ChatEvent::SendMessage(
                    self.server,
                    self.src.clone(),
                    self.dst.clone(),
                    self.message.clone(),
                ));
                self.messages.push(Message {
                    me: true,
                    content: self.message.clone(),
                });
                self.message.clear();
            }
        });
    }

    fn receive_clients(
        &mut self,
        events: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    ) {
        events.push_back(ChatEvent::SetPage(ClientsPage::new(
            server, username, clients,
        )));
    }

    fn receive_message(&mut self, sender: UserName, content: String) {
        if sender == self.dst {
            self.messages.push(Message { me: false, content });
        } else {
            log::info!("Received message from sender '{}', ignoring", sender);
        }
    }
}
