use crate::browser::egui::CentralPanel;
use crate::browser::egui::Color32;
use crate::browser::egui::Image;
use crate::browser::egui::Key;
use crate::browser::egui::Label;
use crate::browser::egui::Pos2;
use crate::browser::egui::RichText;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use regex::Regex;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

const ROOVERI_LOGO: &[u8] = include_bytes!("../../resources/rooveri.png");

#[derive(Clone)]
enum BrowserState {
    Idle,
    Loading,
    Error(String),
    Content(ContentDisplay),
}

#[derive(Clone)]
enum BrowserEvent {
    Visit(String),
    SetState(BrowserState),
}

type BrowserEvents = CircularBuffer<BrowserEvent>;

pub struct Browser {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    query: String,
    state: BrowserState,
    events: CircularBuffer<BrowserEvent>,
}

const BUFFER_LEN: usize = 1024;

impl Browser {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            query: String::new(),
            state: BrowserState::Idle,
            events: CircularBuffer::new(BUFFER_LEN),
        }
    }

    fn send_request(&mut self) -> BrowserState {
        let Some((id, address)) = self.query.split_once('/') else {
            return BrowserState::Error(
                "Malformed address, the address should be formatted like this <NodeId>/<ContentId>"
                    .to_string(),
            );
        };

        let Ok(id) = id.parse::<u8>() else {
            return BrowserState::Error(format!("{} is not a <NodeId>", id));
        };

        let Ok(address) = to_allocvec(address) else {
            return BrowserState::Error(
                "Could not serialize the specified <ContentId>".to_string(),
            );
        };

        self.message_sender.send((id, address));
        BrowserState::Loading
    }

    fn handle_response(&mut self, sender: NodeId, response: Vec<u8>) -> BrowserState {
        if let Ok(response) = from_bytes::<ContentResponse>(&response) {
            BrowserState::Content(ContentDisplay::new(sender, response))
        } else {
            BrowserState::Error(format!(
                "Malformed response received by <NodeId> {}",
                sender
            ))
        }
    }
}

impl App for Browser {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Read a message
        if let Ok((sender, response)) = self.message_receiver.try_recv() {
            self.state = self.handle_response(sender, response);
        }

        // Draw search bar
        egui::TopBottomPanel::top("Search bar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                if ui.button("Prev").clicked() {}
                if ui.button("Next").clicked() {}
                ui.text_edit_singleline(&mut self.query);
                if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Search").clicked() {
                    self.state = self.send_request();
                }
            });
        });

        match &mut self.state {
            BrowserState::Idle => {
                //ui.heading("Welcome");
            }

            BrowserState::Loading => {
                //ui.spinner();
            }

            BrowserState::Error(message) => {
                //ui.heading("Error");
                //ui.label(message.clone());
            }

            BrowserState::Content(display) => display.ui(&mut self.events, ctx),
        }
    }
}

#[derive(Clone)]
struct ContentDisplay {
    server: NodeId,
    content: ContentResponse,
}

impl ContentDisplay {
    fn new(server: NodeId, content: ContentResponse) -> Self {
        Self { server, content }
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        match &self.content {
            ContentResponse::List(addresses) => self.show_list(events, addresses, ctx),
            ContentResponse::Content(address, content_type, content) => {
                self.show_content(events, content_type, content, ctx)
            }
            ContentResponse::ContentNotFound(address) => {
                self.show_content_not_found(events, address);
            }
        }
    }

    fn show_list(
        &self,
        events: &mut BrowserEvents,
        addresses: &Vec<ContentId>,
        ctx: &egui::Context,
    ) {
        egui::CentralPanel::default().show(ctx, |ui| {
            for address in addresses {
                if ui.link(address).clicked() {
                    events.add(BrowserEvent::Visit(address.clone()));
                    events.add(BrowserEvent::SetState(BrowserState::Loading));
                }
            }
        });
    }

    fn show_content(
        &self,
        events: &mut BrowserEvents,
        content_type: &ContentType,
        content: &Vec<u8>,
        ctx: &egui::Context,
    ) {
        egui::CentralPanel::default().show(ctx, |ui| {
            match content_type {
                ContentType::Text => {
                    // Parse text file
                    let re = Regex::new(r"\[(\d+/\S+)\]").unwrap();
                    let haystack = String::from_utf8(content.to_vec()).unwrap();
                    let mut text_start = 0;
                    ui.horizontal_wrapped(|ui| {
                        for (id, caps) in re.captures_iter(&haystack).enumerate() {
                            if let Some(needle) = caps.get(1) {
                                ui.label(&haystack[text_start..needle.start() - 1]);
                                if ui.link(needle.as_str()).clicked() {
                                    events.add(BrowserEvent::Visit(needle.as_str().to_string()));
                                    events.add(BrowserEvent::SetState(BrowserState::Loading));
                                }
                                text_start = needle.end() + 1;
                            }
                        }
                    });
                }

                ContentType::Image => todo!("Image format not supported"),

                ContentType::Audio => todo!("Audio format not supported"),
            }
        });
    }

    fn show_content_not_found(&self, events: &mut BrowserEvents, address: &ContentId) {
        events.add(BrowserEvent::SetState(BrowserState::Error(format!(
            "Content {} not found",
            address
        ))));
    }
}

fn query(server: NodeId, address: &String) -> String {
    format!("{}/{}", server, address)
}
