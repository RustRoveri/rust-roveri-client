use crate::browser::egui::CentralPanel;
use crate::browser::egui::Color32;
use crate::browser::egui::Image;
use crate::browser::egui::Key;
use crate::browser::egui::Pos2;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentAddress, FloodId, FragmentId, GuiMessage, SessionId};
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

enum BrowserState {
    Idle,
    Loading,
    Error(String),
    Showing(ContentResponse),
}

impl BrowserState {
    fn is_searching(&self) -> bool {
        matches!(&self, BrowserState::Loading)
    }
}

pub struct Browser {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    message_queue: CircularBuffer<GuiMessage>,
    query: String,
    state: BrowserState,
}

const BUFFER_LEN: usize = 1024;

impl Browser {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            message_queue: CircularBuffer::new(BUFFER_LEN),
            query: String::new(),
            state: BrowserState::Idle,
        }
    }

    fn send_request(&mut self) -> BrowserState {
        let Some((id, address)) = self.query.split_once('/') else {
            return BrowserState::Error(
                "Malformed address, the address should be formatted like this <NodeId>/<ContentAddress>"
                .to_string()
            );
        };

        let Ok(id) = id.parse::<u8>() else {
            return BrowserState::Error(format!("<NodeId> {} is not between the u8 range", id));
        };

        let Ok(address) = to_allocvec(address) else {
            return BrowserState::Error(
                "Could not serialize the specified <ContentAddress>".to_string(),
            );
        };

        self.message_sender.send((id, address));
        BrowserState::Loading
    }

    fn handle_response(&mut self, sender: NodeId, response: Vec<u8>) -> BrowserState {
        if let Ok(response) = from_bytes::<ContentResponse>(&response) {
            BrowserState::Showing(response)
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

        // Draw
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.query);
                if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Search").clicked() {
                    self.state = self.send_request();
                }
            });

            ui.separator();

            match &self.state {
                BrowserState::Idle => {
                    ui.heading("Welcome");
                }
                BrowserState::Loading => {
                    ui.spinner();
                }
                BrowserState::Error(message) => {
                    ui.heading("Error");
                    ui.label(message);
                }
                BrowserState::Showing(response) => {
                    match response {
                        ContentResponse::List(addresses) => {
                            for address in addresses.iter() {
                                if ui.link(address).clicked() {
                                    self.query = address.clone();
                                    self.message_queue.add(address);
                                }
                            }
                        },
                        _ => todo!(),
                    }
                }
            }
        });
    }
}
