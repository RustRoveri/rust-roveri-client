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
use rust_roveri_api::Password;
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
    SendMessage(NodeId, UserName, String),
    Error(String),
}

type ChatEvents = VecDeque<ChatEvent>;

pub struct Chat {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    events: ChatEvents,
    page: Box<dyn ChatPage>,

    // Error message
    error: String,
    error_show: bool,
}

const BUFFER_LEN: usize = 1024;

impl Chat {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            //page: LoginPage::new(),
            page: MessagesPage::new(0, "giovanni".to_string(), "marco".to_string()),
            events: VecDeque::new(),
            error: String::new(),
            error_show: false,
        }
    }

    fn send_register_request(&mut self, server: NodeId, username: UserName, password: Password) {
        if let Ok(bytes) = to_allocvec(&ChatRequest::Register(username, password)) {
            self.message_sender.send((server, bytes));
        } else {
            self.events
                .push_back(ChatEvent::Error("Unexpected".to_string()));
        }
    }

    fn send_login_request(&mut self, server: NodeId, username: UserName, password: Password) {
        if let Ok(bytes) = to_allocvec(&ChatRequest::Login(username, password)) {
            self.message_sender.send((server, bytes));
        } else {
            self.events
                .push_back(ChatEvent::Error("Unexpected".to_string()));
        }
    }

    fn send_logout_request(&mut self, server: NodeId, username: UserName) {
        if let Ok(bytes) = to_allocvec(&ChatRequest::Logout(username)) {
            self.message_sender.send((server, bytes));
        } else {
            self.events
                .push_back(ChatEvent::Error("Unexpected".to_string()));
        }
    }

    fn send_message_request(&mut self, server: NodeId, username: UserName, message: String) {
        if let Ok(bytes) = to_allocvec(&ChatRequest::Message(username, message)) {
            self.message_sender.send((server, bytes));
        } else {
            self.events
                .push_back(ChatEvent::Error("Could not send message".to_string()));
        }
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) {
        if let Ok(response) = from_bytes::<ChatResponse>(&response) {
            match response {
                ChatResponse::ClientList(username, clients) => {
                    self.page
                        .receive_clients(&mut self.events, server, username, clients);
                }

                ChatResponse::RegisterFailure(username) => {
                    self.events.push_back(ChatEvent::Error(format!(
                        "Could not sign up with user {}",
                        username
                    )));
                }

                ChatResponse::LoginFailure(username) => {
                    self.events.push_back(ChatEvent::Error(format!(
                        "Could not log in with user {}",
                        username
                    )));
                }

                ChatResponse::LogoutFailure(username) => {
                    self.events.push_back(ChatEvent::Error(format!(
                        "Could not log out with user {}",
                        username
                    )));
                }

                ChatResponse::LogoutSuccess(username) => {
                    log::info!("User logged out correctly");
                }

                ChatResponse::Message(username, message) => {
                    self.page.receive_message(username, message);
                }

                ChatResponse::MessageFailure(message) => {
                    self.events.push_back(ChatEvent::Error(message));
                }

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
}

impl App for Chat {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Use dynamic dispatch do draw page
        self.page.ui(&mut self.events, ctx);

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
                    self.send_register_request(server, username, password);
                }
                ChatEvent::Login(server, username, password) => {
                    self.send_login_request(server, username, password);
                }
                ChatEvent::Logout(server, username) => {
                    self.send_logout_request(server, username);
                }
                ChatEvent::SendMessage(server, username, message) => {
                    self.send_message_request(server, username, message);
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

trait ChatPage {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context);

    fn receive_clients(
        &mut self,
        events: &mut ChatEvents,
        server: NodeId,
        username: UserName,
        clients: Vec<UserName>,
    ) {
        // If you are not in the SignupPage, LoginPage or the ClientsPage
        // you should ignore the client list being updated
        log::info!("Ignoring client list")
    }

    fn receive_message(&mut self, sender: UserName, content: String) {
        // If you are not in the MessagesPage you should ignore messages
        log::info!("Ignoring message")
    }
}

#[derive(Clone)]
struct SignupPage {
    server: String,
    username: String,
    loading: bool,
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
            loading: false,
            password: String::new(),
            password_repeat: String::new(),
            showing: false,
            showing_repeat: false,
        })
    }
}

impl ChatPage for SignupPage {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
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

            if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Sign up").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                    if self.password == self.password_repeat {
                        events.push_back(ChatEvent::Signup(
                            server,
                            self.username.clone(),
                            self.password.clone(),
                        ));
                        self.loading = true;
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

            if self.loading {
                ui.spinner();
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
}

struct LoginPage {
    server: String,
    username: String,
    password: String,
    loading: bool,
    showing: bool,
}

impl LoginPage {
    fn new() -> Box<dyn ChatPage> {
        Box::new(Self {
            server: String::new(),
            username: String::new(),
            password: String::new(),
            loading: false,
            showing: false,
        })
    }
}

impl ChatPage for LoginPage {
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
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

            if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Login").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                    events.push_back(ChatEvent::Login(
                        server,
                        self.username.clone(),
                        self.password.clone(),
                    ));
                    self.loading = true;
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

            if self.loading {
                ui.spinner();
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
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(format!("Client list for server {}", self.server));
            if ui.button("Log out").clicked() {
                events.push_back(ChatEvent::Logout(self.server, self.username.clone()));
                events.push_back(ChatEvent::SetPage(LoginPage::new()));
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
        });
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
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {

        egui::TopBottomPanel::bottom("Message").show(ctx, |ui| {
            ui.horizontal(|ui| {
                // Create logout
                let logout = egui::Button::new("Log out").ui(ui);

                // Create submit button
                let submit = egui::Button::new("Submit").ui(ui);

                // Create message bar
                let text_edit_id = egui::Id::new("message_bar");
                ui.add(
                    egui::TextEdit::singleline(&mut self.message)
                        .id(text_edit_id)
                        .desired_width(f32::INFINITY),
                );
                ui.memory_mut(|mem| mem.request_focus(text_edit_id));

                if self.message.len() > 0
                    && (ctx.input(|i| i.key_pressed(Key::Enter)) || submit.clicked())
                {
                    events.push_back(ChatEvent::SendMessage(
                        self.server,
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

                if logout.clicked() {
                    events.push_back(ChatEvent::Logout(self.server, self.src.clone()));
                    events.push_back(ChatEvent::SetPage(LoginPage::new()));
                }
            });
        });

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(&self.dst);

            egui::ScrollArea::vertical().show(ui, |ui| {
                let available_width = ui.available_width();
                ui.set_width(available_width); // Set the width of the content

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
        });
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
