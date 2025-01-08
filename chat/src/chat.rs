use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use eframe::App;
use image::GenericImageView;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use regex::Regex;
use rust_roveri_api::ChatRequest;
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
    Home(HomePage),
    Chat(ChatPage),
    Error(ErrorPage),
    Connecting(ConnectingPage),
}

#[derive(Clone)]
enum ChatEvent {
    Register(NodeId, UserName),
    PushMessage(Message),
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
            state: ChatState::Home(HomePage::new()),
            events: CircularBuffer::new(BUFFER_LEN),
        }
    }

    fn send_register_request(&mut self, server: NodeId, username: UserName) -> ChatState {
        let Ok(bytes) = to_allocvec(&ChatRequest::Register(username)) else {
            return ChatState::Error(ErrorPage::new());
        };

        self.message_sender.send((server, bytes));
        ChatState::Connecting(ConnectingPage::new())
    }
}

impl App for Chat {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw page
        match &mut self.state {
            ChatState::Home(page) => page.ui(&mut self.events, ctx),
            ChatState::Chat(page) => {}
            ChatState::Error(page) => {}
            ChatState::Connecting(page) => {}
        }
    }
}

struct HomePage {
    server: String,
    username: String,
}
impl HomePage {
    fn new() -> Self {
        Self {
            server: String::new(),
            username: String::new(),
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Register to a chat server");
            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.server);
                ui.label("<NodeId>");
            });
            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.username);
                ui.label("<UserName>");
            });
            if ui.button("Connect").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                }
            }
        });
    }
}

#[derive(Clone)]
struct Message {
    author: UserName,
    content: String,
}
struct ChatPage {
    server: NodeId,
    messages: Vec<Message>,
}
impl ChatPage {
    fn new(server: NodeId) -> Self {
        Self {
            server,
            messages: Vec::new(),
        }
    }
}

struct ErrorPage {}
impl ErrorPage {
    fn new() -> Self {
        Self {}
    }
}
struct ConnectingPage {}
impl ConnectingPage {
    fn new() -> Self {
        Self {}
    }
}
