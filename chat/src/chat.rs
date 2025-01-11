use crate::chat::egui::Key;
use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use eframe::egui::Widget;
use eframe::App;
use postcard::{from_bytes, to_allocvec};
use rust_roveri_api::ChatRequest;
use rust_roveri_api::ChatResponse;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::LoginError;
use rust_roveri_api::LogoutError;
use rust_roveri_api::MessageError;
use rust_roveri_api::Password;
use rust_roveri_api::RegisterError;
use rust_roveri_api::UserName;
use rust_roveri_api::{ContentName, FloodId, GuiMessage};
use std::collections::VecDeque;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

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
    windows: Vec<ChatWindow>,
}

impl Chat {
    pub fn new() -> Self {
        Chat {
            windows: Vec::new(),
        }
    }

    pub fn add_client(
        &mut self,
        message_sender: Sender<GuiMessage>,
        message_receiver: Receiver<GuiMessage>,
    ) {
        let window = ChatWindow::new(message_sender, message_receiver);
        self.windows.push(window);
    }
}

impl App for Chat {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        for (id, window) in self.windows.iter_mut().enumerate() {
            let window_ui = egui::Window::new(format!("Chat {}", id))
                .default_pos(window.position)
                .resizable(true)
                .collapsible(true);

            window_ui.show(ctx, |ui| {
                window.ui(ctx, ui);
            });
        }
    }
}

pub struct ChatWindow {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    events: ChatEvents,
    page: Box<dyn ChatPage + Send>,
    position: egui::Pos2,

    // Error message
    error: String,
    error_show: bool,
}

const BUFFER_LEN: usize = 1024;

impl ChatWindow {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            events: VecDeque::new(),
            page: LoginPage::new(),
            // page: MessagesPage::new(0, "giovanni".to_string(), "marco".to_string()),
            position: egui::Pos2::new(0.0, 0.0),
            error: String::new(),
            error_show: false,
        }
    }

    fn send_request(&mut self, server: NodeId, request: ChatRequest) {
        if let Ok(bytes) = to_allocvec(&request) {
            println!("Sending request {:?} to {}", request, server);
            self.message_sender.send((server, bytes));
        } else {
            //self.events
            //    .push_back(ChatEvent::Error(format!("Could not send request: {}", request)));
            self.events
                .push_back(ChatEvent::Error("Cannot serialize request".to_string()));
        }
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) {
        if let Ok(response) = from_bytes::<ChatResponse>(&response) {
            match response {
                ChatResponse::ClientList(username, clients) => {
                    self.page
                        .receive_clients(&mut self.events, server, username, clients);
                }

                ChatResponse::RegisterFailure(username, error) => match error {
                    RegisterError::AlreadyRegistered => self.events.push_back(ChatEvent::Error(
                        format!("User {} already registered", username),
                    )),
                },

                ChatResponse::LoginFailure(username, error) => {
                    match error {
                        LoginError::NotRegistered => self.events.push_back(ChatEvent::Error(
                            format!("User {} is not registered", username),
                        )),
                        LoginError::AlreadyLogged => self.events.push_back(ChatEvent::Error(
                            format!("User {} is already logged", username),
                        )),
                        LoginError::WrongPassword => self.events.push_back(ChatEvent::Error(
                            format!("Wrong password for user {}", username),
                        )),
                    }
                }

                ChatResponse::LogoutFailure(username, error) => match error {
                    LogoutError::NotRegistered => self.events.push_back(ChatEvent::Error(format!(
                        "User {} is not registered, could not log out",
                        username
                    ))),
                    LogoutError::NotLogged => self.events.push_back(ChatEvent::Error(format!(
                        "User {} is not logged, could not log out",
                        username
                    ))),
                    LogoutError::InvalidNodeId => self.events.push_back(ChatEvent::Error(format!(
                        "Current <NodeId> does not belong to user {}, could not log out",
                        username
                    ))),
                },

                ChatResponse::LogoutSuccess(username) => {
                    log::info!("User logged out correctly");
                }

                ChatResponse::Message(username, message) => {
                    self.page.receive_message(username, message);
                }

                ChatResponse::MessageFailure(error) => match error {
                    MessageError::RecipientNotLogged(username) => {
                        self.events.push_back(ChatEvent::Error(format!(
                            "Recipient {} not logged in, could not forward message",
                            username,
                        )))
                    }
                    MessageError::RecipientNotRegistered(username) => {
                        self.events.push_back(ChatEvent::Error(format!(
                            "Recipient {} not registered, could not forward message",
                            username,
                        )))
                    }
                    MessageError::SenderNotLogged(username) => {
                        self.events.push_back(ChatEvent::Error(format!(
                            "Sender {} not logged in, could not send message",
                            username,
                        )))
                    }
                },

                ChatResponse::InternalServerError(message) => {
                    self.events.push_back(ChatEvent::Error(message));
                }
            }
        } else {
            self.events.push_back(ChatEvent::Error(format!(
                "Malformed response received by <NodeId> {}",
                server
            )));
        }
    }

    fn ui(&mut self, ctx: &egui::Context, ui: &mut egui::Ui) {
        // Use dynamic dispatch do draw page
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
        if let Ok((server, response)) = self.message_receiver.try_recv() {
            self.handle_response(server, response);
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

trait ChatPage: Send {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context, ui: &mut egui::Ui);

    fn receive_clients(
        &mut self,
        events: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    );

    // If you are not in the MessagesPage you should ignore messages
    fn receive_message(&mut self, sender: UserName, content: String) {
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
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context, ui: &mut egui::Ui) {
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
                    "{} is not a <NodeId>",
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
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context, ui: &mut egui::Ui) {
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

    fn set_clients(&mut self, clients: Vec<UserName>) {
        self.clients = clients;
    }
}

impl ChatPage for ClientsPage {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading(format!("Client list for server {}", self.server));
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
    scrolled: bool,
    messages: Vec<Message>,
    message: String,
}

impl MessagesPage {
    fn new(server: NodeId, src: UserName, dst: UserName) -> Box<dyn ChatPage> {
        Box::new(Self {
            server,
            src,
            dst,
            scrolled: true,
            messages: Vec::new(),
            message: String::new(),
        })
    }

    fn send_message(&mut self, content: String) {
        self.messages.push(Message { me: true, content });
    }
}

impl ChatPage for MessagesPage {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading(format!("Chatting with {} at {}", &self.dst, &self.server));

        egui::ScrollArea::vertical().show(ui, |ui| {
            ui.set_width(ui.available_width());

            for message in self.messages.iter() {
                if message.me {
                    ui.label(format!("Me: {}", &message.content));
                } else {
                    ui.colored_label(egui::Color32::GRAY, &message.content);
                }
            }

            if !self.scrolled {
                ui.scroll_to_cursor(Some(egui::Align::BOTTOM));
                self.scrolled = true;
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

            if self.message.len() > 0 && submit.clicked() {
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
                self.scrolled = false;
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
            self.scrolled = false;
        } else {
            log::info!("Received message from sender {}, ignoring", sender);
        }
    }
}
