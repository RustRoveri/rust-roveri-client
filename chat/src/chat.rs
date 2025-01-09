use crate::chat::egui::Key;
use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use eframe::App;
use image::GenericImageView;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use regex::Regex;
use rust_roveri_api::ChatRequest;
use rust_roveri_api::ChatResponse;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::UserName;
use rust_roveri_api::{ContentName, FloodId, GuiMessage};
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

enum ChatState {
    Signup(SignupPage),
    Clients(ClientsPage),
    Chat(ChatPage),
    Error(ErrorPage),
    Connecting(ConnectingPage),
}

#[derive(Clone)]
enum ChatEvent {
    Signup(NodeId, UserName),
    Chat(NodeId, UserName, UserName),
    PushMessage(Message),
    Error(String),
    Home,
}

type ChatEvents = CircularBuffer<ChatEvent>;

pub struct Chat {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    events: ChatEvents,
    state: ChatState,
}

const BUFFER_LEN: usize = 1024;

impl Chat {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            state: ChatState::Signup(SignupPage::new()),
            events: CircularBuffer::new(BUFFER_LEN),
        }
    }

    fn send_register_request(&mut self, server: NodeId, username: UserName) -> ChatState {
        let Ok(bytes) = to_allocvec(&ChatRequest::Register(username)) else {
            return ChatState::Error(ErrorPage::new("Malformed username".to_string()));
        };

        self.message_sender.send((server, bytes));
        ChatState::Connecting(ConnectingPage::new())
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) -> ChatState {
        let Ok(response) = from_bytes::<ChatResponse>(&response) else {
            return ChatState::Error(ErrorPage::new(format!(
                "Malformed response received by <NodeId> {}",
                server
            )));
        };

        match response {
            ChatResponse::ClientList(clients) => todo!("ClientList is not yet supported"),
            _ => todo!(),
        }
    }
}

impl App for Chat {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw page
        match &mut self.state {
            ChatState::Signup(page) => page.ui(&mut self.events, ctx),
            ChatState::Clients(page) => page.ui(&mut self.events, ctx),
            ChatState::Chat(page) => todo!(),
            ChatState::Error(page) => page.ui(&mut self.events, ctx),
            ChatState::Connecting(page) => todo!(),
        }

        while let Ok(event) = self.events.remove() {
            match event {
                ChatEvent::Signup(server, username) => {
                    self.send_register_request(server, username);
                }
                ChatEvent::Chat(server, src, dst) => {
                    self.state = ChatState::Chat(ChatPage::new(server, src, dst));
                }
                ChatEvent::PushMessage(message) => match &mut self.state {
                    ChatState::Chat(page) => page.receive_message(message),
                    _ => log::info!("Ignoring received message"),
                },
                ChatEvent::Error(message) => {
                    self.state = ChatState::Error(ErrorPage::new(message));
                },
                ChatEvent::Home => {
                    self.state = ChatState::Signup(SignupPage::new());
                }
            }
        }
    }
}

struct SignupPage {
    server: String,
    username: String,
    loading: bool,
}
impl SignupPage {
    fn new() -> Self {
        Self {
            server: String::new(),
            username: String::new(),
            loading: false,
        }
    }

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

            if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Sign up").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                    events.add(ChatEvent::Signup(server, self.username.clone()));
                    self.loading = true;
                } else {
                    events.add(ChatEvent::Error(format!(
                        "{} is not a <NodeId>",
                        self.server
                    )));
                }
            }

            if self.loading {
                ui.spinner();
            }
        });
    }
}

struct ClientsPage {
    server: NodeId,
    username: UserName,
    clients: Vec<UserName>,
}

impl ClientsPage {
    fn new(server: NodeId, username: UserName, clients: Vec<UserName>) -> Self {
        Self {
            server,
            username,
            clients,
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(format!("Client list for server {}", self.server));
            for client in self.clients.iter() {
                if ui.link(client).clicked() {
                    events.add(ChatEvent::Chat(self.server, self.username.clone(), client.clone()));
                }
            }
        });
    }

    fn set_clients(&mut self, clients: Vec<UserName>) {
        self.clients = clients;
    }
}

#[derive(Clone)]
struct Message {
    me: bool,
    content: String,
}

struct ChatPage {
    server: NodeId,
    src: UserName,
    dst: UserName,
    messages: Vec<Message>,
}

impl ChatPage {
    fn new(server: NodeId, src: UserName, dst: UserName) -> Self {
        Self {
            server,
            src,
            dst,
            messages: Vec::new(),
        }
    }

    fn receive_message(&mut self, message: Message) {
        self.messages.push(message);
    }
}

struct ErrorPage {
    message: String,
}

impl ErrorPage {
    fn new(message: String) -> Self {
        Self { message }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Error");
            ui.label(&self.message);
            if ui.button("Ok").clicked() {
                events.add(ChatEvent::Home);
            }
        });
    }
}

struct ConnectingPage {}
impl ConnectingPage {
    fn new() -> Self {
        Self {}
    }
}
